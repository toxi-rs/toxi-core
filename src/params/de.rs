//! Turning captured segments into a handler's parameter type.
//!
//! Written by hand rather than routed through `serde_json`, so that a segment
//! that looks like a number is still a string unless the handler asked for a
//! number, and so that a failure can name the parameter that was wrong.

use serde::de::{
    DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor,
};
use serde::forward_to_deserialize_any;

use super::{Params, ParamsError};

// --- Deserializing a whole parameter set -----------------------------------

impl<'de> Deserializer<'de> for &'de Params {
    type Error = ParamsError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        self.deserialize_map(visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_map(ParamsMap {
            params: self,
            index: 0,
        })
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, ParamsError> {
        self.deserialize_map(visitor)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_seq(ParamsSeq {
            params: self,
            index: 0,
        })
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, ParamsError> {
        if self.entries.len() != len {
            return Err(ParamsError::shape(format!(
                "the route captured {} path parameters but the handler asked for {len}",
                self.entries.len()
            )));
        }
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, ParamsError> {
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ParamsError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_some(self)
    }

    // A handler asking for a single scalar - `Path<String>`, `Path<u32>` -
    // only makes sense when the route declares exactly one parameter, so
    // hand that one segment over rather than the whole map. Forwarding
    // these to `deserialize_any` sent a map to an i64 visitor instead,
    // which is what `Path<i64>` on `/thing/:id` used to fail with.
    sole_param! {
        deserialize_bool, deserialize_i8, deserialize_i16, deserialize_i32,
        deserialize_i64, deserialize_i128, deserialize_u8, deserialize_u16,
        deserialize_u32, deserialize_u64, deserialize_u128, deserialize_f32,
        deserialize_f64, deserialize_char, deserialize_str, deserialize_string,
        deserialize_bytes, deserialize_byte_buf, deserialize_enum_sole,
    }

    forward_to_deserialize_any! {
        unit unit_struct identifier ignored_any
    }
}

/// Delegate a scalar request to the one captured segment.
macro_rules! sole_param {
    ($($method:ident),* $(,)?) => {
        $(sole_param!(@one $method);)*
    };
    (@one deserialize_enum_sole) => {
        fn deserialize_enum<V: Visitor<'de>>(
            self,
            name: &'static str,
            variants: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, ParamsError> {
            self.sole()?.deserialize_enum(name, variants, visitor)
        }
    };
    (@one $method:ident) => {
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
            self.sole()?.$method(visitor)
        }
    };
}
use sole_param;

trait SoleParam<'de> {
    fn sole(self) -> Result<Captured<'de>, ParamsError>;
}

impl<'de> SoleParam<'de> for &'de Params {
    fn sole(self) -> Result<Captured<'de>, ParamsError> {
        match self.entries.as_slice() {
            [(name, value)] => Ok(Captured { name, value }),
            other => Err(ParamsError::shape(format!(
                "the handler asked for a single path parameter but the route captured {}",
                other.len()
            ))),
        }
    }
}

struct ParamsMap<'de> {
    params: &'de Params,
    index: usize,
}

impl<'de> MapAccess<'de> for ParamsMap<'de> {
    type Error = ParamsError;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, ParamsError> {
        match self.params.entries.get(self.index) {
            Some((name, _)) => seed.deserialize(Captured { name, value: name }).map(Some),
            None => Ok(None),
        }
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, ParamsError> {
        let (name, value) = self
            .params
            .entries
            .get(self.index)
            .ok_or_else(|| ParamsError::shape("asked for a value past the end of the parameters"))?;
        self.index += 1;
        seed.deserialize(Captured { name, value })
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.params.entries.len() - self.index)
    }
}

struct ParamsSeq<'de> {
    params: &'de Params,
    index: usize,
}

impl<'de> SeqAccess<'de> for ParamsSeq<'de> {
    type Error = ParamsError;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, ParamsError> {
        match self.params.entries.get(self.index) {
            Some((name, value)) => {
                self.index += 1;
                seed.deserialize(Captured { name, value }).map(Some)
            }
            None => Ok(None),
        }
    }

    fn size_hint(&self) -> Option<usize> {
        Some(self.params.entries.len() - self.index)
    }
}

// --- Deserializing one captured segment ------------------------------------

/// One captured segment on its way into a typed field. The name travels with it
/// only so that a failure can say which parameter was wrong.
struct Captured<'de> {
    name: &'de str,
    value: &'de str,
}

macro_rules! parse_into {
    ($method:ident, $visit:ident, $ty:ty, $label:literal) => {
        fn $method<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
            match self.value.parse::<$ty>() {
                Ok(parsed) => visitor.$visit(parsed),
                Err(_) => Err(ParamsError::wrong_type(self.name, self.value, $label)),
            }
        }
    };
}

impl<'de> Deserializer<'de> for Captured<'de> {
    type Error = ParamsError;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_borrowed_str(self.value)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_borrowed_str(self.value)
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_borrowed_str(self.value)
    }

    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_borrowed_bytes(self.value.as_bytes())
    }

    fn deserialize_byte_buf<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        self.deserialize_bytes(visitor)
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        match self.value {
            "true" | "1" | "yes" | "on" => visitor.visit_bool(true),
            "false" | "0" | "no" | "off" => visitor.visit_bool(false),
            _ => Err(ParamsError::wrong_type(self.name, self.value, "boolean")),
        }
    }

    fn deserialize_char<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        let mut chars = self.value.chars();
        match (chars.next(), chars.next()) {
            (Some(c), None) => visitor.visit_char(c),
            _ => Err(ParamsError::wrong_type(
                self.name,
                self.value,
                "single character",
            )),
        }
    }

    parse_into!(deserialize_i8, visit_i8, i8, "8-bit integer");
    parse_into!(deserialize_i16, visit_i16, i16, "16-bit integer");
    parse_into!(deserialize_i32, visit_i32, i32, "32-bit integer");
    parse_into!(deserialize_i64, visit_i64, i64, "64-bit integer");
    parse_into!(deserialize_i128, visit_i128, i128, "128-bit integer");
    parse_into!(deserialize_u8, visit_u8, u8, "8-bit unsigned integer");
    parse_into!(deserialize_u16, visit_u16, u16, "16-bit unsigned integer");
    parse_into!(deserialize_u32, visit_u32, u32, "32-bit unsigned integer");
    parse_into!(deserialize_u64, visit_u64, u64, "64-bit unsigned integer");
    parse_into!(deserialize_u128, visit_u128, u128, "128-bit unsigned integer");
    parse_into!(deserialize_f32, visit_f32, f32, "number");
    parse_into!(deserialize_f64, visit_f64, f64, "number");

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_some(self)
    }

    fn deserialize_unit<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ParamsError> {
        visitor.visit_unit()
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, ParamsError> {
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, ParamsError> {
        Err(ParamsError::wrong_type(self.name, self.value, "sequence"))
    }

    fn deserialize_tuple<V: Visitor<'de>>(
        self,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, ParamsError> {
        Err(ParamsError::wrong_type(self.name, self.value, "tuple"))
    }

    fn deserialize_tuple_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, ParamsError> {
        Err(ParamsError::wrong_type(self.name, self.value, "tuple"))
    }

    fn deserialize_map<V: Visitor<'de>>(self, _visitor: V) -> Result<V::Value, ParamsError> {
        Err(ParamsError::wrong_type(self.name, self.value, "map"))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, ParamsError> {
        Err(ParamsError::wrong_type(self.name, self.value, "struct"))
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _name: &'static str,
        _variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, ParamsError> {
        visitor.visit_enum(UnitVariant { value: self.value })
    }

    fn deserialize_identifier<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_borrowed_str(self.value)
    }

    fn deserialize_ignored_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, ParamsError> {
        visitor.visit_unit()
    }
}

/// A path segment can only name a unit variant - there is nowhere in a URI
/// segment to put a variant's payload.
struct UnitVariant<'de> {
    value: &'de str,
}

impl<'de> EnumAccess<'de> for UnitVariant<'de> {
    type Error = ParamsError;
    type Variant = Self;

    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self), ParamsError> {
        let value = seed.deserialize(Captured {
            name: self.value,
            value: self.value,
        })?;
        Ok((value, self))
    }
}

impl<'de> VariantAccess<'de> for UnitVariant<'de> {
    type Error = ParamsError;

    fn unit_variant(self) -> Result<(), ParamsError> {
        Ok(())
    }

    fn newtype_variant_seed<T: DeserializeSeed<'de>>(self, _seed: T) -> Result<T::Value, ParamsError> {
        Err(ParamsError::shape(
            "a path parameter can only name a unit variant",
        ))
    }

    fn tuple_variant<V: Visitor<'de>>(
        self,
        _len: usize,
        _visitor: V,
    ) -> Result<V::Value, ParamsError> {
        Err(ParamsError::shape(
            "a path parameter can only name a unit variant",
        ))
    }

    fn struct_variant<V: Visitor<'de>>(
        self,
        _fields: &'static [&'static str],
        _visitor: V,
    ) -> Result<V::Value, ParamsError> {
        Err(ParamsError::shape(
            "a path parameter can only name a unit variant",
        ))
    }
}
