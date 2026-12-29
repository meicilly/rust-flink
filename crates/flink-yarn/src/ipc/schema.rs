//! Internal proto2 field declarations shared by IPC, YARN and token storage.
use super::protobuf_wire::*;
use rh_common_error::Result;

/// Most fields use the codec of their Rust type. A field may select a
/// different representation, e.g. `i32 as Sint32` for a ZigZag call ID.
pub(crate) trait FieldCodec<T = Self>: Sized {
    const WIRE: WireType;
    fn write(value: &T, buf: &mut Vec<u8>);
    fn required(value: &mut T, buf: &[u8], depth: usize) -> Result<usize>;

    fn optional(slot: &mut Option<T>, buf: &[u8], depth: usize) -> Result<usize>
    where
        T: Default,
    {
        Self::required(slot.get_or_insert_with(T::default), buf, depth)
    }

    fn repeated(items: &mut Vec<T>, buf: &[u8], depth: usize) -> Result<usize>
    where
        T: Default,
    {
        let mut value = T::default();
        let used = Self::required(&mut value, buf, depth)?;
        items.push(value);
        Ok(used)
    }
}

pub(crate) struct Sint32;

macro_rules! scalar {
    ($codec:ty, $ty:ty, $wire:ident, $encode:expr, $decode:expr) => {
        impl FieldCodec<$ty> for $codec {
            const WIRE: WireType = WireType::$wire;
            fn write(value: &$ty, buf: &mut Vec<u8>) {
                $encode(*value, buf);
            }
            fn required(value: &mut $ty, buf: &[u8], _: usize) -> Result<usize> {
                let (decoded, used) = $decode(buf)?;
                *value = decoded;
                Ok(used)
            }
        }
    };
}

scalar!(i32, i32, Varint, encode_int32, decode_int32);
scalar!(u32, u32, Varint, encode_uint32, decode_uint32);
scalar!(i64, i64, Varint, encode_int64, decode_int64);
scalar!(u64, u64, Varint, encode_varint, decode_varint);
scalar!(bool, bool, Varint, encode_bool, decode_bool);
scalar!(Sint32, i32, Varint, encode_sint32, decode_sint32);
scalar!(
    f32,
    f32,
    Fixed32,
    |v: f32, b| encode_fixed32(v.to_bits(), b),
    |b| decode_fixed32(b).map(|(v, n)| (f32::from_bits(v), n))
);

impl FieldCodec for String {
    const WIRE: WireType = WireType::LengthDelimited;

    fn write(value: &Self, buf: &mut Vec<u8>) {
        encode_string(value, buf);
    }

    fn required(value: &mut Self, buf: &[u8], _: usize) -> Result<usize> {
        let (text, used) = decode_string(buf)?;
        text.clone_into(value);
        Ok(used)
    }
}

impl FieldCodec for Vec<u8> {
    const WIRE: WireType = WireType::LengthDelimited;

    fn write(value: &Self, buf: &mut Vec<u8>) {
        encode_bytes(value, buf);
    }

    fn required(value: &mut Self, buf: &[u8], _: usize) -> Result<usize> {
        let (bytes, used) = decode_bytes(buf)?;
        bytes.clone_into(value);
        Ok(used)
    }
}

// A repeated occurrence of a singular embedded message merges its fields.
// Pass the depth through nested decoders, including recursive exception causes.
pub(crate) trait Embedded: ProtoMessage {
    fn merge_proto(&mut self, buf: &[u8], depth: usize) -> Result<()>;
}

impl<T: Embedded> FieldCodec for T {
    const WIRE: WireType = WireType::LengthDelimited;

    fn write(value: &Self, buf: &mut Vec<u8>) {
        value.encode_delimited(buf);
    }

    fn required(value: &mut Self, buf: &[u8], depth: usize) -> Result<usize> {
        if depth >= 100 {
            return Err(invalid("protobuf nesting limit exceeded"));
        }
        let (payload, used) = decode_delimited(buf)?;
        value.merge_proto(payload, depth + 1)?;
        Ok(used)
    }
}

impl<T: Embedded> FieldCodec<Box<T>> for T {
    const WIRE: WireType = WireType::LengthDelimited;

    fn write(value: &Box<T>, buf: &mut Vec<u8>) {
        value.encode_delimited(buf);
    }

    fn required(value: &mut Box<T>, buf: &[u8], depth: usize) -> Result<usize> {
        <T as FieldCodec>::required(value, buf, depth)
    }
}

// Keep field numbers, cardinality and Rust types in one place for both
// directions. Only required fields use the presence mask (tags 1..=4 here).
macro_rules! message {
    (
        $(#[$attr:meta])* $vis:vis struct $name:ident {
            $($(#[$doc:meta])* $num:literal $mode:ident $field:ident: $ty:ty $(as $codec:ty)?,)*
        }
    ) => {
        $(#[$attr])*
        #[derive(Clone, Default, PartialEq)]
        $vis struct $name {
            $(
                $(#[$doc])*
                pub $field: message!(@type $mode $ty),
            )*
        }

        impl $crate::ipc::ProtoMessage for $name {
            fn encode_proto(&self, buf: &mut Vec<u8>) {
                use $crate::ipc::{protobuf_wire::encode_key, schema::FieldCodec};
                $(
                    {
                        type Codec = message!(@codec $ty $(as $codec)?);
                        for value in message!(@values $mode self.$field) {
                            encode_key($num, <Codec as FieldCodec<$ty>>::WIRE, buf);
                            <Codec as FieldCodec<$ty>>::write(value, buf);
                        }
                    }
                )*
            }

            fn decode_proto(buf: &[u8]) -> rh_common_error::Result<Self> {
                use $crate::ipc::schema::Embedded;
                let mut value = Self::default();
                value.merge_proto(buf, 0)?;
                Ok(value)
            }
        }

        impl $crate::ipc::schema::Embedded for $name {
            fn merge_proto(&mut self, mut buf: &[u8], depth: usize) -> rh_common_error::Result<()> {
                use $crate::ipc::{protobuf_wire::{decode_key, invalid, skip_field}, schema::FieldCodec};
                let mut missing = 0u64 $(| message!(@mask $mode $num))*;
                while !buf.is_empty() {
                    let (number, wire, key_len) = decode_key(buf)?;
                    buf = &buf[key_len..];
                    let used = match number {
                        $($num => {
                            type Codec = message!(@codec $ty $(as $codec)?);
                            if wire != <Codec as FieldCodec<$ty>>::WIRE {
                                return Err(invalid(concat!("wrong wire type for ", stringify!($name), ".", stringify!($field))));
                            }
                            missing &= !message!(@mask $mode $num);
                            <Codec as FieldCodec<$ty>>::$mode(&mut self.$field, buf, depth)?
                        },)*
                        _ => skip_field(wire, buf)?,
                    };
                    buf = &buf[used..];
                }
                if missing != 0 {
                    return Err(invalid(format!("missing required {} field {}", stringify!($name), missing.trailing_zeros())));
                }
                Ok(())
            }
        }
    };
    (@type optional $ty:ty) => { Option<$ty> };
    (@type repeated $ty:ty) => { Vec<$ty> };
    (@type required $ty:ty) => { $ty };
    (@codec $ty:ty as $codec:ty) => { $codec };
    (@codec $ty:ty) => { $ty };
    (@values required $field:expr) => { std::iter::once(&$field) };
    (@values $mode:ident $field:expr) => { $field.iter() };
    (@mask required $num:literal) => { 1u64 << $num };
    (@mask $mode:ident $num:literal) => { 0u64 };
}
pub(crate) use message;

// Expose the names from the Java schemas as constants alongside Rust variants.
macro_rules! enumeration {
    ($(#[$attr:meta])* pub enum $name:ident { $($variant:ident = $number:literal ($java:ident),)+ }) => {
        $(#[$attr])*
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
        #[repr(i32)]
        pub enum $name {
            $(#[doc = concat!("Hadoop `", stringify!($java), "`.")]
            $variant = $number,)+
        }

        impl $name {
            $(#[doc = concat!("Java name for [`Self::", stringify!($variant), "`].")]
            pub const $java: Self = Self::$variant;)+
        }

        impl Default for $name {
            fn default() -> Self {
                enumeration!(@first $($variant)+)
            }
        }

        impl TryFrom<i32> for $name {
            type Error = rh_common_error::RhError;

            fn try_from(value: i32) -> rh_common_error::Result<Self> {
                match value {
                    $($number => Ok(Self::$variant),)+
                    _ => Err($crate::ipc::protobuf_wire::invalid(concat!("unknown ", stringify!($name)))),
                }
            }
        }

        impl $crate::ipc::schema::FieldCodec for $name {
            const WIRE: $crate::ipc::WireType = $crate::ipc::WireType::Varint;

            fn write(value: &Self, buf: &mut Vec<u8>) {
                $crate::ipc::protobuf_wire::encode_enum(*value as i32, buf);
            }

            fn required(value: &mut Self, buf: &[u8], _: usize) -> rh_common_error::Result<usize> {
                let (number, used) = $crate::ipc::protobuf_wire::decode_enum(buf)?;
                *value = Self::try_from(number)?;
                Ok(used)
            }

            // Proto2 treats an unrecognized optional enum value as an
            // unknown field, preserving any earlier recognized value.
            fn optional(slot: &mut Option<Self>, buf: &[u8], _: usize) -> rh_common_error::Result<usize> {
                let (number, used) = $crate::ipc::protobuf_wire::decode_enum(buf)?;
                if let Ok(value) = Self::try_from(number) {
                    *slot = Some(value);
                }
                Ok(used)
            }
        }
    };
    (@first $first:ident $($rest:ident)*) => { Self::$first };
}
pub(crate) use enumeration;

macro_rules! redacted_debug {
    ($name:ident) => {
        impl std::fmt::Debug for $name {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($name), "(<redacted>)"))
            }
        }
    };
}
pub(crate) use redacted_debug;
