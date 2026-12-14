//! Streaming serialization framework with an interface based on `serde::ser`.
//!
//! The two most important traits in this module are [`ToStream`] and [`Encoder`].
//!
//!  - **A type that implements `ToStream` is a data structure** that can be
//!    encoded to any stream format supported by `destream`, and conversely
//!  - **A type that implements `Encoder` is a data format** that can
//!    encode any supported data structure into its format-specific output.
//!
//! # The ToStream trait
//!
//! `destream` provides [`ToStream`] implementations for many Rust primitive and
//! standard library types. The complete list is below. All of these can be
//! encoded automatically using `destream`.
//!
//! # Implementations of `ToStream` provided by `destream`
//!
//!  - **Primitive types**:
//!    - bool
//!    - i8, i16, i32, i64, i128, isize
//!    - u8, u16, u32, u64, u128, usize
//!    - f32, f64
//!    - str
//!    - &T and &mut T
//!  - **Compound types**:
//!    - \[T\]
//!    - \[T; 0\] through \[T; 32\]
//!    - tuples up to size 16
//!  - **Common standard library types**:
//!    - String
//!    - Option\<T\>
//!    - Result\<T, E\>
//!    - PhantomData\<T\>
//!  - **Other common types**:
//!    - Bytes
//!    - Uuid
//!  - **Wrapper types**:
//!    - Arc\<T\>
//!    - Box\<T\>
//!  - **Collection types**:
//!    - BTreeMap\<K, V\>
//!    - BTreeSet\<T\>
//!    - BinaryHeap\<T\>
//!    - HashMap\<K, V, H\>
//!    - HashSet\<T, H\>
//!    - LinkedList\<T\>
//!    - VecDeque\<T\>
//!    - Vec\<T\>
//!
//! # The IntoStream trait
//!
//! Often when encoding a stream, a value needs to be encoded which may outlive the calling function
//! context. For this reason, the `encode_map`, `encode_seq`, and `encode_stream` methods accept
//! a value which implements [`IntoStream`]. A borrow of a `ToStream` value automatically implements
//! `IntoStream`, so you can still call `encode_*` on a borrowed value, but with the advantage
//! that you can also encode an owned value into a stream of any lifetime by implementing
//! `IntoStream`.
//!
//! # Implementations of `IntoStream` provided by `destream`
//!
//!  - All `ToStream` types above, except \[T; 0\] through \[T; 32\] and Arc\<T\>
//!  - &T and &mut T
//!  - MapStream<Item = Result<(K, V), E>>
//!  - SeqStream<Item = Result<T, E>>
//!
//! Enable support for `SmallVec` using the `smallvec` feature flag.

use std::convert::Infallible;
use std::fmt;

use bytes::Bytes;
use futures::{stream, Stream, StreamExt};
use uuid::Uuid;

mod events;
mod impls;

pub use events::Event;

macro_rules! primitive_arrays {
    ($($ty:ty: $encode:ident, $try_encode:ident;)*) => {$(
        #[doc = concat!("Encode an array of ", stringify!($ty), " values.")]
        fn $encode<T, S>(self, chunks: S) -> Result<Self::Ok, Self::Error>
        where
            T: IntoIterator<Item = $ty> + Send + Unpin + 'en,
            S: Stream<Item = T> + Send + Unpin + 'en,
            T::IntoIter: Send + Unpin + 'en,
        {
            self.$try_encode(chunks.map(Ok))
        }

        #[doc = concat!("Encode fallible blocks of ", stringify!($ty), " values as one array.")]
        fn $try_encode<T, S>(self, chunks: S) -> Result<Self::Ok, Self::Error>
        where
            T: IntoIterator<Item = $ty> + Send + Unpin + 'en,
            S: Stream<Item = Result<T, Self::Error>> + Send + Unpin + 'en,
            T::IntoIter: Send + Unpin + 'en,
        {
            encode_array_as_seq(self, chunks)
        }
    )*};
}

macro_rules! array_pairs {
    ($($ty:ty: $try_encode:ident;)*) => {$(
        /// Encode pairs as a sequence, or as an interleaved array in a packed format.
        fn $try_encode<T, S>(self, chunks: S) -> Result<Self::Ok, Self::Error>
        where
            T: IntoIterator<Item = [$ty; 2]> + Send + Unpin + 'en,
            S: Stream<Item = Result<T, Self::Error>> + Send + Unpin + 'en,
            T::IntoIter: Send + Unpin + 'en,
        {
            encode_array_as_seq(
                self,
                chunks.map(|chunk| chunk.map(|pairs| pairs.into_iter().map(|[re, im]| (re, im)))),
            )
        }
    )*};
}

fn encode_array_as_seq<'en, E, T, S>(encoder: E, chunks: S) -> Result<E::Ok, E::Error>
where
    E: Encoder<'en>,
    T: IntoIterator + 'en,
    T::Item: IntoStream<'en> + Send + 'en,
    T::IntoIter: Send + 'en,
    S: Stream<Item = Result<T, E::Error>> + Send + 'en,
{
    let values = chunks.map(|chunk| match chunk {
        Ok(chunk) => futures::future::Either::Left(stream::iter(chunk.into_iter().map(Ok))),
        Err(error) => futures::future::Either::Right(stream::iter([Err(error)])),
    });
    encoder.try_encode_seq_stream(values.flatten())
}

/// A stream encoding error
pub trait Error {
    fn custom<I: fmt::Display>(info: I) -> Self;
}

impl Error for Infallible {
    fn custom<I: fmt::Display>(_info: I) -> Self {
        panic!("Infallible operation failed!")
    }
}

/// Disambiguate a map from a sequence when encoding a stream.
pub struct MapStream<K, V, S: Stream<Item = (K, V)>> {
    source: S,
}

impl<'en, K: IntoStream<'en> + 'en, V: IntoStream<'en> + 'en, S: Stream<Item = (K, V)> + 'en>
    MapStream<K, V, S>
{
    fn into_inner(self) -> S {
        self.source
    }
}

impl<K, V, S: Stream<Item = (K, V)>> From<S> for MapStream<K, V, S> {
    fn from(source: S) -> Self {
        Self { source }
    }
}

/// Returned from `Encoder::encode_map`.
pub trait EncodeMap<'en> {
    /// Must match the `Ok` type of the parent [`Encoder`].
    type Ok: Send + Unpin + 'en;

    /// Must match the `Error` type of the parent [`Encoder`].
    type Error: Error + Send + Unpin + 'en;

    /// Encode a map key.
    ///
    /// If possible, `ToStream` implementations are encouraged to use `encode_entry` instead as it
    /// may be implemented more efficiently in some formats compared to a pair of calls to
    /// `encode_key` and `encode_value`.
    fn encode_key<T: IntoStream<'en> + 'en>(&mut self, key: T) -> Result<(), Self::Error>;

    /// Encode a map value.
    ///
    /// # Panics
    ///
    /// Calling `encode_value` before `encode_key` is incorrect and is allowed to panic or produce
    /// bogus results.
    fn encode_value<T: IntoStream<'en> + 'en>(&mut self, value: T) -> Result<(), Self::Error>;

    /// Encode a map entry consisting of a key and a value.
    ///
    /// The default implementation delegates to [`encode_key`] and [`encode_value`].
    /// This is appropriate for encoders that do not care about performance or are not able to
    /// optimize `encode_entry` any further.
    ///
    /// [`ToStream`]: ../trait.ToStream.html
    /// [`encode_key`]: #tymethod.encode_key
    /// [`encode_value`]: #tymethod.encode_value
    fn encode_entry<K: IntoStream<'en> + 'en, V: IntoStream<'en> + 'en>(
        &mut self,
        key: K,
        value: V,
    ) -> Result<(), Self::Error> {
        self.encode_key(key)?;
        self.encode_value(value)
    }

    /// Finish encoding the map.
    fn end(self) -> Result<Self::Ok, Self::Error>;
}

/// Disambiguate a sequence from a map when encoding a stream.
pub struct SeqStream<T, S: Stream<Item = T>> {
    source: S,
}

impl<'en, T: IntoStream<'en> + 'en, S: Stream<Item = T> + 'en> SeqStream<T, S> {
    fn into_inner(self) -> S {
        self.source
    }
}

impl<T, S: Stream<Item = T>> From<S> for SeqStream<T, S> {
    fn from(source: S) -> Self {
        Self { source }
    }
}

/// Returned from `Encoder::encode_seq`.
pub trait EncodeSeq<'en> {
    /// Must match the `Ok` type of the parent [`Encoder`].
    type Ok: Send + Unpin + 'en;

    /// Must match the `Error` type of the parent [`Encoder`].
    type Error: Error + Send + Unpin + 'en;

    /// Encode the next element in the sequence.
    fn encode_element<V: IntoStream<'en> + 'en>(&mut self, value: V) -> Result<(), Self::Error>;

    /// Finish encoding the sequence.
    fn end(self) -> Result<Self::Ok, Self::Error>;
}

/// Returned from `Encoder::encode_tuple`.
pub trait EncodeTuple<'en> {
    /// Must match the `Ok` type of the parent [`Encoder`].
    type Ok: Send + Unpin + 'en;

    /// Must match the `Error` type of the parent [`Encoder`].
    type Error: Error + Send + Unpin + 'en;

    /// Encode the next element in the tuple.
    fn encode_element<V: IntoStream<'en> + 'en>(&mut self, value: V) -> Result<(), Self::Error>;

    /// Finish encoding the tuple.
    fn end(self) -> Result<Self::Ok, Self::Error>;
}

/// A data format that can encode any data structure supported by destream.
///
/// Based on `serde::ser::Serializer`.
pub trait Encoder<'en>: Sized {
    /// The output type produced by this [`Encoder`].
    /// Concrete encoders choose how it is consumed, for example as a byte stream
    /// or a future producing a materialized value. Generic consumers that poll
    /// output as a stream must require `Self::Ok: Stream` explicitly.
    type Ok: Send + Unpin + 'en;

    /// The type returned when an encoding error is encountered.
    type Error: Error + Send + Unpin + 'en;

    /// Type returned from [`encode_map`] for streaming the content of the map.
    ///
    /// [`encode_map`]: #tymethod.encode_map
    type EncodeMap: EncodeMap<'en, Ok = Self::Ok, Error = Self::Error>;

    /// Type returned from [`encode_seq`] for streaming the content of the sequence.
    ///
    /// [`encode_seq`]: #tymethod.encode_seq
    type EncodeSeq: EncodeSeq<'en, Ok = Self::Ok, Error = Self::Error>;

    /// Type returned from [`encode_tuple`] for streaming the content of the tuple.
    ///
    /// [`encode_tuple`]: #tymethod.encode_tuple
    type EncodeTuple: EncodeTuple<'en, Ok = Self::Ok, Error = Self::Error>;

    /// Encode one value from a fallible, pull-based structural [`Event`] stream.
    /// The stream may borrow its input and need not implement `Unpin`. Recursive
    /// value owners use an explicit frame stack and delegate only leaves through
    /// ordinary encoding; events alone do not prevent call-stack exhaustion.
    fn encode_events<T, S>(self, events: S) -> Result<Self::Ok, Self::Error>
    where
        T: IntoStream<'en> + 'en,
        S: Stream<Item = Result<Event<T>, Self::Error>> + Send + 'en;

    /// Encode a `bool`.
    fn encode_bool(self, v: bool) -> Result<Self::Ok, Self::Error>;

    /// Encode an `i8`.
    fn encode_i8(self, v: i8) -> Result<Self::Ok, Self::Error>;

    /// Encode an `i16`.
    fn encode_i16(self, v: i16) -> Result<Self::Ok, Self::Error>;

    /// Encode an `i32`.
    fn encode_i32(self, v: i32) -> Result<Self::Ok, Self::Error>;

    /// Encode an `i64`.
    fn encode_i64(self, v: i64) -> Result<Self::Ok, Self::Error>;

    /// Encode a `u8`.
    fn encode_u8(self, v: u8) -> Result<Self::Ok, Self::Error>;

    /// Encode a `u16`.
    fn encode_u16(self, v: u16) -> Result<Self::Ok, Self::Error>;

    /// Encode a `u32`.
    fn encode_u32(self, v: u32) -> Result<Self::Ok, Self::Error>;

    /// Encode a `u64`.
    fn encode_u64(self, v: u64) -> Result<Self::Ok, Self::Error>;

    /// Encode an `f32` value.
    fn encode_f32(self, v: f32) -> Result<Self::Ok, Self::Error>;

    /// Encode an `f64` value.
    fn encode_f64(self, v: f64) -> Result<Self::Ok, Self::Error>;

    primitive_arrays! {
        bool: encode_array_bool, try_encode_array_bool;
        i8: encode_array_i8, try_encode_array_i8;
        i16: encode_array_i16, try_encode_array_i16;
        i32: encode_array_i32, try_encode_array_i32;
        i64: encode_array_i64, try_encode_array_i64;
        u8: encode_array_u8, try_encode_array_u8;
        u16: encode_array_u16, try_encode_array_u16;
        u32: encode_array_u32, try_encode_array_u32;
        u64: encode_array_u64, try_encode_array_u64;
        f32: encode_array_f32, try_encode_array_f32;
        f64: encode_array_f64, try_encode_array_f64;
    }

    array_pairs! {
        f32: try_encode_array_f32_pairs;
        f64: try_encode_array_f64_pairs;
    }

    /// Encode a sequence from a fallible stream of values.
    fn try_encode_seq_stream<T, S>(self, values: S) -> Result<Self::Ok, Self::Error>
    where
        T: IntoStream<'en> + Send + 'en,
        S: Stream<Item = Result<T, Self::Error>> + Send + 'en,
    {
        self.encode_events(
            stream::iter([Ok(Event::SeqStart(None))])
                .chain(values.map(|value| value.map(Event::Value)))
                .chain(stream::iter([Ok(Event::End)])),
        )
    }

    /// Encode borrowed or owned UTF-8 text. The encoder may retain the input
    /// for the output lifetime; ownership and cloning are not required.
    ///
    /// ```
    /// use destream::en::Encoder;
    /// fn borrowed<'en, E: Encoder<'en>>(e: E, s: &'en str) -> Result<E::Ok, E::Error> {
    ///     e.encode_str(s)
    /// }
    /// fn owned<'en, E: Encoder<'en>>(e: E, s: String) -> Result<E::Ok, E::Error> {
    ///     e.encode_str(s)
    /// }
    /// ```
    ///
    /// ```compile_fail
    /// use destream::en::Encoder;
    /// fn temporary<'en, E: Encoder<'en>>(e: E) -> Result<E::Ok, E::Error> {
    ///     let text = String::from("temporary");
    ///     e.encode_str(text.as_str())
    /// }
    /// ```
    fn encode_str<S: AsRef<str> + Send + 'en>(self, v: S) -> Result<Self::Ok, Self::Error>;

    /// Encode a [`None`] value.
    ///
    /// [`None`]: https://doc.rust-lang.org/std/option/enum.Option.html#variant.None
    fn encode_none(self) -> Result<Self::Ok, Self::Error>;

    /// Encode a [`Some(T)`] value.
    ///
    /// [`Some(T)`]: https://doc.rust-lang.org/std/option/enum.Option.html#variant.Some
    fn encode_some<T: IntoStream<'en> + 'en>(self, value: T) -> Result<Self::Ok, Self::Error>;

    /// Encode a `()` value.
    fn encode_unit(self) -> Result<Self::Ok, Self::Error>;

    /// Encode a binary value.
    fn encode_bytes<B: Into<Bytes>>(self, bytes: B) -> Result<Self::Ok, Self::Error>;

    /// Encode a Uuid.
    fn encode_uuid(self, uuid: Uuid) -> Result<Self::Ok, Self::Error>;

    /// Begin encoding a map.
    /// This call must be followed by zero or more calls to `encode_key` and `encode_value`,
    /// then `end`.
    ///
    /// The argument is the number of elements in the map, which may or may not be computable before
    /// iterating over the map.
    fn encode_map(self, len: Option<usize>) -> Result<Self::EncodeMap, Self::Error>;

    /// Given a stream of encodable key-value pairs, return a stream encoded as a map.
    fn encode_map_stream<K, V, S>(self, map: S) -> Result<Self::Ok, Self::Error>
    where
        K: IntoStream<'en> + 'en,
        V: IntoStream<'en> + 'en,
        S: Stream<Item = (K, V)> + Send + Unpin + 'en;

    /// Begin encoding a variably sized sequence.
    /// This call must be followed by zero or more calls to `encode_element`, then `end`.
    ///
    /// The argument is the number of elements in the sequence, which may or may not be computable
    /// before iterating over the sequence.
    fn encode_seq(self, len: Option<usize>) -> Result<Self::EncodeSeq, Self::Error>;

    /// Given a stream of encodable values, return a stream encoded as a sequence.
    fn encode_seq_stream<T, S>(self, seq: S) -> Result<Self::Ok, Self::Error>
    where
        T: IntoStream<'en> + 'en,
        S: Stream<Item = T> + Send + Unpin + 'en;

    /// Begin encoding a statically sized sequence whose length will be known at decoding time
    /// without looking at the encoded data.
    /// This call must be followed by zero or more calls to `encode_element`, then `end`.
    fn encode_tuple(self, len: usize) -> Result<Self::EncodeTuple, Self::Error>;

    /// Collect an iterator of bytes.
    fn collect_bytes<B: IntoIterator<Item = u8>>(self, bytes: B) -> Result<Self::Ok, Self::Error>;

    /// Collect an iterator as a sequence.
    ///
    /// The default implementation encodes each item yielded by the iterator using [`encode_seq`].
    /// Implementors should not need to override this method.
    ///
    /// [`encode_seq`]: #tymethod.encode_seq
    fn collect_seq<T, I>(self, iter: I) -> Result<Self::Ok, Self::Error>
    where
        T: IntoStream<'en> + 'en,
        I: IntoIterator<Item = T>,
    {
        let iter = iter.into_iter();
        let mut encoder = self.encode_seq(iterator_len_hint(&iter))?;
        for item in iter {
            encoder.encode_element(item)?;
        }

        encoder.end()
    }

    /// Collect an iterator as a map.
    ///
    /// The default implementation encodes each pair yielded by the iterator using [`encode_map`].
    /// Implementors should not need to override this method.
    ///
    /// [`encode_map`]: #tymethod.encode_map
    fn collect_map<K, V, I>(self, iter: I) -> Result<Self::Ok, Self::Error>
    where
        K: IntoStream<'en> + 'en,
        V: IntoStream<'en> + 'en,
        I: IntoIterator<Item = (K, V)>,
    {
        let iter = iter.into_iter();
        let mut encoder = self.encode_map(iterator_len_hint(&iter))?;
        for (key, value) in iter {
            encoder.encode_entry(key, value)?;
        }

        encoder.end()
    }

    /// Format a string immediately, returning any formatting error before
    /// producing a stream. The input need not outlive the output stream.
    ///
    /// The default implementation owns the formatted text. Encoders may override
    /// this to format directly into their output buffer.
    fn collect_str<T: fmt::Display + ?Sized>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        let mut text = String::new();
        fmt::write(&mut text, format_args!("{value}"))
            .map_err(|_| Self::Error::custom("failed to format string"))?;

        self.encode_str(text)
    }
}

/// A data structure which can be borrowed to serialize into any supported stream encoding.
pub trait ToStream<'en> {
    /// Serialize this value into the given encoder.
    fn to_stream<E: Encoder<'en>>(&'en self, encoder: E) -> Result<E::Ok, E::Error>;
}

/// A data structure that can be serialized into any supported stream encoding.
///
/// This trait is automatically implemented for a borrow of [`ToStream`], so prefer implementing
/// [`ToStream`] itself.
pub trait IntoStream<'en> {
    /// Take ownership of this value and serialize it into the given encoder.
    fn into_stream<E: Encoder<'en>>(self, encoder: E) -> Result<E::Ok, E::Error>;
}

fn iterator_len_hint<I>(iter: &I) -> Option<usize>
where
    I: Iterator,
{
    match iter.size_hint() {
        (lo, Some(hi)) if lo == hi => Some(lo),
        _ => None,
    }
}
