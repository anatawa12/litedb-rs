use crate::bson;
use crate::bson::TotalOrd;
use crate::buffer_reader::BufferReader;
use crate::buffer_writer::BufferWriter;
use crate::constants::MAX_INDEX_KEY_LENGTH;
use crate::file_io::get_key_length;
use crate::{ParseError, ParseResult};
use bson::BsonType;
use either::Either;
use std::cmp::Ordering;
use std::convert::Infallible;
use std::fmt::{Debug, Formatter};
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::ops::{Deref, Index, IndexMut, Neg};

// TODO: Implement the CompareOptions struct
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompareOptions(pub i32);

#[allow(dead_code)]
impl CompareOptions {
    pub const IGNORE_CASE: CompareOptions = CompareOptions(1);
    pub const IGNORE_KANA_TYPE: CompareOptions = CompareOptions(8);
    pub const IGNORE_NON_SPACE: CompareOptions = CompareOptions(2);
    pub const IGNORE_SYMBOLS: CompareOptions = CompareOptions(4);
    pub const IGNORE_WIDTH: CompareOptions = CompareOptions(16);
    pub const ORDINAL: CompareOptions = CompareOptions(1073741824);
    pub const STRING_SORT: CompareOptions = CompareOptions(536870912);
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Collation {
    pub lcid: i32,
    pub sort_options: CompareOptions,
}

impl Default for Collation {
    fn default() -> Self {
        Collation {
            lcid: 127,                             // invariant
            sort_options: CompareOptions::ORDINAL, // we only support ordinal order
        }
    }
}

const _: () = {
    // static aserts
    assert!(size_of::<Collation>() == size_of::<u64>());
};

impl Collation {
    pub fn new(lcid: i32, sort_options: CompareOptions) -> Self {
        Collation { lcid, sort_options }
    }

    pub(crate) fn compare(&self, left: &bson::Value, right: &bson::Value) -> Ordering {
        use bson::Value::*;
        match (left, right) {
            (String(l), String(r)) => l.cmp_cs_ordinal(r), // TODO: compare with collation settings
            (l, r) => l.total_cmp(r),
        }
    }

    //    pub(crate) fn sql_like(&self, left: &str, right: &str) -> bool {
    //    }
}

#[repr(transparent)]
pub struct BufferSlice {
    buffer: [u8],
}

impl BufferSlice {
    pub fn new(buffer: &[u8]) -> &Self {
        unsafe { &*(buffer as *const _ as *const Self) }
    }

    pub fn new_mut(buffer: &mut [u8]) -> &mut Self {
        unsafe { &mut *(buffer as *mut _ as *mut Self) }
    }

    pub fn len(&self) -> usize {
        self.buffer.len()
    }
}

impl BufferSlice {
    pub fn read_bool(&self, offset: usize) -> bool {
        self.buffer[offset] != 0
    }

    pub fn read_byte(&self, offset: usize) -> u8 {
        self.buffer[offset]
    }

    pub fn read_u8(&self, offset: usize) -> u8 {
        self.buffer[offset]
    }

    #[allow(dead_code)]
    pub fn read_i16(&self, offset: usize) -> i16 {
        i16::from_le_bytes(self.buffer[offset..][..2].try_into().unwrap())
    }

    pub fn read_i32(&self, offset: usize) -> i32 {
        i32::from_le_bytes(self.buffer[offset..][..4].try_into().unwrap())
    }

    pub fn read_i64(&self, offset: usize) -> i64 {
        i64::from_le_bytes(self.buffer[offset..][..8].try_into().unwrap())
    }

    pub fn read_u16(&self, offset: usize) -> u16 {
        u16::from_le_bytes(self.buffer[offset..][..2].try_into().unwrap())
    }

    pub fn read_u32(&self, offset: usize) -> u32 {
        u32::from_le_bytes(self.buffer[offset..][..4].try_into().unwrap())
    }

    #[cfg(test)]
    pub fn read_f64(&self, offset: usize) -> f64 {
        f64::from_le_bytes(self.buffer[offset..][..8].try_into().unwrap())
    }

    pub fn read_bytes(&self, offset: usize, length: usize) -> &[u8] {
        &self.buffer[offset..][..length]
    }

    pub fn try_read_bytes(&self, offset: usize, length: usize) -> ParseResult<&[u8]> {
        self.buffer
            .get(offset..)
            .and_then(|bytes| bytes.get(..length))
            .ok_or_else(ParseError::invalid_bson)
    }

    fn try_read_array<const N: usize>(&self, offset: usize) -> ParseResult<[u8; N]> {
        Ok(self.try_read_bytes(offset, N)?.try_into().unwrap())
    }

    pub(crate) fn try_slice(&self, offset: usize, count: usize) -> ParseResult<&Self> {
        self.try_read_bytes(offset, count).map(Self::new)
    }

    pub fn read_string(&self, offset: usize, length: usize) -> ParseResult<&str> {
        std::str::from_utf8(self.try_read_bytes(offset, length)?)
            .map_err(|_| ParseError::invalid_bson())
    }

    pub fn read_date_time(&self, offset: usize) -> ParseResult<bson::DateTime> {
        bson::DateTime::from_ticks(u64::from_le_bytes(self.try_read_array(offset)?))
            .ok_or_else(ParseError::invalid_bson)
    }

    pub fn read_page_address(&self, offset: usize) -> PageAddress {
        PageAddress::new(self.read_u32(offset), self.read_byte(offset + 4))
    }

    pub fn read_index_key(&self, offset: usize) -> ParseResult<bson::Value> {
        // extended length: use two bytes for type and length pair
        let [type_byte] = self.try_read_array(offset)?;
        let type_ =
            BsonType::from_u8(type_byte & 0b0011_1111).ok_or_else(ParseError::invalid_bson)?;

        // RustChange: no out of bounds are allowed so we check for length byte before access
        let length = if matches!(type_, BsonType::Binary | BsonType::String) {
            let [length_byte] = self.try_read_array(offset + 1)?;
            ((type_byte as usize & 0b1100_0000) << 2) | (length_byte as usize)
        } else {
            0
        };

        let offset = offset + 1; // length byte might not be used

        let value = match type_ {
            BsonType::MinValue => bson::Value::MinValue,
            BsonType::Null => bson::Value::Null,
            BsonType::Int32 => bson::Value::Int32(i32::from_le_bytes(self.try_read_array(offset)?)),
            BsonType::Int64 => bson::Value::Int64(i64::from_le_bytes(self.try_read_array(offset)?)),
            BsonType::Double => {
                bson::Value::Double(f64::from_le_bytes(self.try_read_array(offset)?))
            }
            BsonType::Decimal => bson::Value::Decimal(
                bson::Decimal128::from_bytes(self.try_read_array(offset)?)
                    .ok_or_else(ParseError::invalid_bson)?,
            ),
            BsonType::String => {
                let offset = offset + 1; // skip length byte
                bson::Value::String(self.read_string(offset, length)?.to_owned())
            }
            BsonType::Document => bson::Value::Document(
                BufferReader::single(self.try_slice(offset, self.len().saturating_sub(offset))?)
                    .read_document()?,
            ),
            BsonType::Array => bson::Value::Array(
                BufferReader::single(self.try_slice(offset, self.len().saturating_sub(offset))?)
                    .read_array()?,
            ),
            BsonType::Binary => {
                let offset = offset + 1; // skip length byte
                bson::Value::Binary(bson::Binary::new(
                    self.try_read_bytes(offset, length)?.to_vec(),
                ))
            }
            BsonType::ObjectId => {
                bson::Value::ObjectId(bson::ObjectId::from_bytes(self.try_read_array(offset)?))
            }
            BsonType::Guid => {
                bson::Value::Guid(bson::Guid::from_bytes(self.try_read_array(offset)?))
            }
            BsonType::Boolean => {
                let [value] = self.try_read_array(offset)?;
                bson::Value::Boolean(value != 0)
            }
            BsonType::DateTime => bson::Value::DateTime(self.read_date_time(offset)?),
            BsonType::MaxValue => bson::Value::MaxValue,
        };

        Ok(value)
    }

    pub(crate) fn slice(&self, offset: usize, count: usize) -> &Self {
        Self::new(&self.buffer[offset..][..count])
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.buffer
    }
}

// writers
impl BufferSlice {
    pub fn write_bool(&mut self, offset: usize, value: bool) {
        self.buffer[offset] = value as u8;
    }

    pub fn write_byte(&mut self, offset: usize, value: u8) {
        self.buffer[offset] = value;
    }

    #[allow(dead_code)]
    pub fn write_i16(&mut self, offset: usize, value: i16) {
        self.buffer[offset..][..2].copy_from_slice(&value.to_le_bytes());
    }

    pub fn write_i32(&mut self, offset: usize, value: i32) {
        self.buffer[offset..][..4].copy_from_slice(&value.to_le_bytes());
    }

    pub fn write_i64(&mut self, offset: usize, value: i64) {
        self.buffer[offset..][..8].copy_from_slice(&value.to_le_bytes());
    }

    pub fn write_u8(&mut self, offset: usize, value: u8) {
        self.buffer[offset] = value;
    }

    pub fn write_u16(&mut self, offset: usize, value: u16) {
        self.buffer[offset..][..2].copy_from_slice(&value.to_le_bytes());
    }

    pub fn write_u32(&mut self, offset: usize, value: u32) {
        self.buffer[offset..][..4].copy_from_slice(&value.to_le_bytes());
    }

    pub fn write_u64(&mut self, offset: usize, value: u64) {
        self.buffer[offset..][..8].copy_from_slice(&value.to_le_bytes());
    }

    pub fn write_f64(&mut self, offset: usize, value: f64) {
        self.buffer[offset..][..8].copy_from_slice(&value.to_le_bytes());
    }

    pub fn write_bytes(&mut self, offset: usize, value: &[u8]) {
        self.buffer[offset..][..value.len()].copy_from_slice(value);
    }

    #[allow(dead_code)]
    pub fn write_string(&mut self, offset: usize, value: &str) {
        self.write_bytes(offset, value.as_bytes());
    }

    pub fn write_date_time(&mut self, offset: usize, value: bson::DateTime) {
        self.write_u64(offset, value.ticks());
    }

    pub fn write_page_address(&mut self, offset: usize, value: PageAddress) {
        self.write_u32(offset, value.page_id());
        self.write_u8(offset + 4, value.index());
    }

    pub fn write_index_key(&mut self, offset: usize, value: &bson::Value) {
        debug_assert!(get_key_length(value) <= MAX_INDEX_KEY_LENGTH);

        fn make_extended_length(tag: BsonType, length: usize) -> [u8; 2] {
            assert!(length <= 1024);

            let type_ = tag as u8;
            let length_lsb = (length & 0xFF) as u8;
            let length_msb = ((length & 0x300) >> 2) as u8;
            [type_ | length_msb, length_lsb]
        }

        match value {
            // variable length values
            bson::Value::Binary(bin) => {
                self.write_bytes(
                    offset,
                    &make_extended_length(BsonType::Binary, bin.bytes().len()),
                );
                self.write_bytes(offset + 2, bin.bytes());
            }
            bson::Value::String(str) => {
                self.write_bytes(offset, &make_extended_length(BsonType::String, str.len()));
                self.write_bytes(offset + 2, str.as_bytes());
            }

            // single tag values
            bson::Value::Null => self.write_u8(offset, BsonType::Null as u8),
            bson::Value::MaxValue => self.write_u8(offset, BsonType::MaxValue as u8),
            bson::Value::MinValue => self.write_u8(offset, BsonType::MinValue as u8),

            // simple values
            bson::Value::Int32(v) => {
                self.write_u8(offset, BsonType::Int32 as u8);
                self.write_i32(offset + 1, *v);
            }
            bson::Value::Int64(v) => {
                self.write_u8(offset, BsonType::Int64 as u8);
                self.write_i64(offset + 1, *v);
            }
            bson::Value::Double(d) => {
                self.write_u8(offset, BsonType::Double as u8);
                self.write_f64(offset + 1, *d);
            }
            bson::Value::Decimal(d) => {
                self.write_u8(offset, BsonType::Decimal as u8);
                self.write_bytes(offset + 1, &d.bytes());
            }
            bson::Value::Boolean(b) => {
                self.write_u8(offset, BsonType::Boolean as u8);
                self.write_bool(offset + 1, *b);
            }
            &bson::Value::DateTime(v) => {
                self.write_u8(offset, BsonType::DateTime as u8);
                self.write_date_time(offset + 1, v);
            }

            bson::Value::Document(d) => {
                self.write_u8(offset, BsonType::Document as u8);
                BufferWriter::single(self.slice_mut(offset + 1, self.len() - offset - 1))
                    .write_document(d)
            }
            bson::Value::Array(a) => {
                self.write_u8(offset, BsonType::Array as u8);
                BufferWriter::single(self.slice_mut(offset + 1, self.len() - offset - 1))
                    .write_array(a)
            }

            bson::Value::ObjectId(oid) => {
                self.write_u8(offset, BsonType::ObjectId as u8);
                self.write_bytes(offset + 1, oid.as_bytes());
            }
            bson::Value::Guid(uuid) => {
                self.write_u8(offset, BsonType::Guid as u8);
                self.write_bytes(offset + 1, uuid.as_bytes());
            }
        }
    }

    pub(crate) fn slice_mut(&mut self, offset: usize, count: usize) -> &mut Self {
        Self::new_mut(&mut self.buffer[offset..][..count])
    }

    #[allow(dead_code)]
    pub fn as_bytes_mut(&mut self) -> &mut [u8] {
        &mut self.buffer
    }
}

#[derive(Debug, Eq, PartialEq, Copy, Clone)]
#[repr(i8)]
pub(crate) enum Order {
    Ascending = 1,
    Descending = -1,
}

impl PartialEq<Ordering> for Order {
    fn eq(&self, other: &Ordering) -> bool {
        *self as i8 == *other as i8
    }
}

impl Neg for Order {
    type Output = Self;

    fn neg(self) -> Self::Output {
        match self {
            Order::Ascending => Order::Descending,
            Order::Descending => Order::Ascending,
        }
    }
}

#[repr(transparent)]
pub(crate) struct CaseInsensitiveStr(str);
#[derive(Clone)]
pub(crate) struct CaseInsensitiveString(pub String);

impl Debug for CaseInsensitiveString {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        Debug::fmt(&self.0, f)
    }
}

impl CaseInsensitiveStr {
    pub(crate) fn new(s: &str) -> &CaseInsensitiveStr {
        // SAFETY: CaseInsensitiveStr is transparent to str
        unsafe { &*(s as *const str as *const CaseInsensitiveStr) }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }
}

impl Hash for CaseInsensitiveStr {
    fn hash<H: Hasher>(&self, state: &mut H) {
        for c in self.0.chars().flat_map(char::to_upper_invariant) {
            state.write_u32(c as u32);
        }
    }
}

impl PartialEq for CaseInsensitiveStr {
    fn eq(&self, other: &Self) -> bool {
        let this = self.0.chars().flat_map(char::to_upper_invariant);
        let other = other.0.chars().flat_map(char::to_upper_invariant);
        this.eq(other)
    }
}

impl Eq for CaseInsensitiveStr {}

// basically string implementation is based on CaseInsensitiveStr
impl std::borrow::Borrow<CaseInsensitiveStr> for CaseInsensitiveString {
    fn borrow(&self) -> &CaseInsensitiveStr {
        self.as_ref()
    }
}

impl AsRef<CaseInsensitiveStr> for CaseInsensitiveString {
    fn as_ref(&self) -> &CaseInsensitiveStr {
        CaseInsensitiveStr::new(&self.0)
    }
}

impl Hash for CaseInsensitiveString {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_ref().hash(state)
    }
}

impl PartialEq for CaseInsensitiveString {
    fn eq(&self, other: &Self) -> bool {
        self.as_ref().eq(other.as_ref())
    }
}

impl Eq for CaseInsensitiveString {}

impl Deref for CaseInsensitiveString {
    type Target = CaseInsensitiveStr;

    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

impl From<String> for CaseInsensitiveString {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<CaseInsensitiveString> for String {
    fn from(value: CaseInsensitiveString) -> Self {
        value.0
    }
}

#[repr(transparent)]
#[derive(Clone)]
pub(super) struct OrdBsonValue<T>(pub T);

impl<T: std::borrow::Borrow<bson::Value>> Eq for OrdBsonValue<T> {}

impl<T: std::borrow::Borrow<bson::Value>> PartialEq<Self> for OrdBsonValue<T> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl<T: std::borrow::Borrow<bson::Value>> PartialOrd for OrdBsonValue<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<T: std::borrow::Borrow<bson::Value>> Ord for OrdBsonValue<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.borrow().total_cmp(other.0.borrow())
    }
}

pub(crate) trait CSharpCharUtils: Sized {
    fn internal_to_char(self) -> char;

    fn to_lower_invariant(self) -> ToLowerInvariant {
        let c = self.internal_to_char();
        if c == '\u{0131}' {
            ToLowerInvariant(Either::Left(true))
        } else {
            ToLowerInvariant(Either::Right(c.to_lowercase()))
        }
    }

    fn to_upper_invariant(self) -> ToUpperInvariant {
        let c = self.internal_to_char();
        if c == '\u{0130}' {
            ToUpperInvariant(Either::Left(true))
        } else {
            ToUpperInvariant(Either::Right(c.to_uppercase()))
        }
    }
}

impl CSharpCharUtils for char {
    fn internal_to_char(self) -> char {
        self
    }
}

pub(crate) struct ToLowerInvariant(Either<bool, std::char::ToLowercase>);

impl Iterator for ToLowerInvariant {
    type Item = char;

    fn next(&mut self) -> Option<Self::Item> {
        // On Windows with InvariantCulture, the LATIN SMALL LETTER DOTLESS I (U+0131)
        // capitalizes to itself, whereas with Rust it capitalizes to LATIN CAPITAL LETTER I (U+0049).
        // We special case it to match the Windows invariant behavior.
        match self.0 {
            Either::Left(ref mut to_consume) => {
                if *to_consume {
                    *to_consume = false;
                    Some('\u{0131}')
                } else {
                    None
                }
            }
            Either::Right(ref mut iter) => iter.next(),
        }
    }
}

pub(crate) struct ToUpperInvariant(Either<bool, std::char::ToUppercase>);

impl Iterator for ToUpperInvariant {
    type Item = char;

    fn next(&mut self) -> Option<Self::Item> {
        // On Windows with InvariantCulture, the LATIN SMALL LETTER DOTLESS I (U+0131)
        // capitalizes to itself, whereas with Rust it capitalizes to LATIN CAPITAL LETTER I (U+0049).
        // We special case it to match the Windows invariant behavior.
        match self.0 {
            Either::Left(ref mut to_consume) => {
                if *to_consume {
                    *to_consume = false;
                    Some('\u{0130}')
                } else {
                    None
                }
            }
            Either::Right(ref mut iter) => iter.next(),
        }
    }
}

#[allow(dead_code)]
pub(crate) trait CSharpStringUtils {
    // see https://github.com/dotnet/runtime/blob/ea63985c1cf56b07324f87c54acb4d49875fa360/src/native/libs/System.Globalization.Native/pal_casing.c
    fn internal_as_str(&self) -> &str;

    fn to_lower_invariant(&self) -> String {
        self.internal_as_str()
            .chars()
            .flat_map(char::to_lower_invariant)
            .collect()
    }
    fn to_upper_invariant(&self) -> String {
        // On Windows with InvariantCulture, the LATIN CAPITAL LETTER I WITH DOT ABOVE (U+0130)
        // lower cases to itself, whereas with Rust it lower cases to LATIN SMALL LETTER I (U+0069).
        // We special case it to match the Windows invariant behavior.
        self.internal_as_str()
            .chars()
            .flat_map(char::to_upper_invariant)
            .collect()
    }

    /// Compares two string in UTF-16 space to match behavior with C#
    fn cmp_cs_ordinal(&self, other: &Self) -> Ordering {
        self.internal_as_str()
            .encode_utf16()
            .cmp(other.internal_as_str().encode_utf16())
    }
}

#[test]
fn cmp_cs_ordinal_test() {
    // very basic cases
    assert_eq!(Ordering::Equal, "hello".cmp_cs_ordinal("hello"));
    assert_eq!(Ordering::Less, "hello".cmp_cs_ordinal("world"));
    assert_eq!(Ordering::Greater, "world".cmp_cs_ordinal("hello"));

    // surrogate case
    // 0x10000 > 0xE000, therefore "\u{10000}" > "\u{E000}" in Rust world
    // However, 0x10000 become [0xD800, 0xDC00] in C# and 0xD800 < 0xE000 so
    // "\u{10000}" < "\u{E000}" in C#
    assert_eq!(Ordering::Less, "\u{10000}".cmp_cs_ordinal("\u{E000}"));
}

impl CSharpStringUtils for str {
    fn internal_as_str(&self) -> &str {
        self
    }
}

pub(crate) trait StrExtension {
    fn as_str(&self) -> &str;
    fn is_word(&self) -> bool {
        self.as_str()
            .chars()
            .enumerate()
            .all(|(i, c)| is_word_char(c, i == 0))
    }
}

impl StrExtension for str {
    fn as_str(&self) -> &str {
        self
    }
}

impl StrExtension for String {
    fn as_str(&self) -> &str {
        self
    }
}

pub(crate) fn is_word_char(c: char, first: bool) -> bool {
    if first {
        is_letter(c) || c == '_' || c == '$'
    } else {
        is_letter_or_digit(c) || c == '_' || c == '$'
    }
}

fn is_letter(c: char) -> bool {
    use unicode_properties::*;
    matches!(
        c.general_category(),
        GeneralCategory::UppercaseLetter
            | GeneralCategory::LowercaseLetter
            | GeneralCategory::TitlecaseLetter
            | GeneralCategory::ModifierLetter
            | GeneralCategory::OtherLetter
    )
}

fn is_letter_or_digit(c: char) -> bool {
    use unicode_properties::*;
    matches!(
        c.general_category(),
        GeneralCategory::UppercaseLetter
            | GeneralCategory::LowercaseLetter
            | GeneralCategory::TitlecaseLetter
            | GeneralCategory::ModifierLetter
            | GeneralCategory::OtherLetter
            | GeneralCategory::DecimalNumber
    )
}

#[allow(dead_code)]
pub(crate) mod checker {
    pub(crate) fn dummy<T: Send>() -> T {
        unimplemented!()
    }
    pub(crate) fn check_sync_send<'a, T: Send + Sync + 'a>(_: T) {}
}

#[derive(Debug)]
pub(crate) struct KeyArena<T>(slab::Slab<T>);

impl<T> KeyArena<T> {
    pub fn new() -> Self {
        Self(slab::Slab::new())
    }

    pub fn alloc(&mut self, value: T) -> ArenaKey<T> {
        ArenaKey(self.0.insert(value), PhantomData)
    }

    pub fn free(&mut self, key: ArenaKey<T>) -> T {
        self.0.remove(key.0)
    }

    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }
}

impl<T> Index<ArenaKey<T>> for KeyArena<T> {
    type Output = T;

    fn index(&self, index: ArenaKey<T>) -> &Self::Output {
        &self.0[index.0]
    }
}

impl<T> IndexMut<ArenaKey<T>> for KeyArena<T> {
    fn index_mut(&mut self, index: ArenaKey<T>) -> &mut Self::Output {
        &mut self.0[index.0]
    }
}

pub(crate) struct ArenaKey<T>(usize, PhantomData<T>);

impl<T> Clone for ArenaKey<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for ArenaKey<T> {}

impl<T> Debug for ArenaKey<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ArenaKey").field(&self.0).finish()
    }
}

impl<T> Eq for ArenaKey<T> {}

impl<T> PartialEq for ArenaKey<T> {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl<T> Hash for ArenaKey<T> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct PageAddress {
    page_id: u32,
    index: u8,
}

impl PageAddress {
    pub const EMPTY: PageAddress = PageAddress {
        page_id: u32::MAX,
        index: u8::MAX,
    };

    pub(crate) fn is_empty(&self) -> bool {
        self.page_id == u32::MAX && self.index == u8::MAX
    }
}

impl PageAddress {
    pub const SERIALIZED_SIZE: usize = 5;

    pub(crate) fn new(page_id: u32, index: u8) -> Self {
        Self { page_id, index }
    }

    pub(crate) fn page_id(&self) -> u32 {
        self.page_id
    }

    pub(crate) fn index(&self) -> u8 {
        self.index
    }
}

pub(super) trait IntoOk<T> {
    fn into_ok1(self) -> T;
}

impl<T> IntoOk<T> for Result<T, Infallible> {
    fn into_ok1(self) -> T {
        match self {
            Ok(ok) => ok,
            Err(e) => match e {},
        }
    }
}
