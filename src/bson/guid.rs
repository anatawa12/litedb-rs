use crate::bson::BsonWriter;
use std::cmp::Ordering;
use std::fmt::{Debug, Formatter};

/// Represents GUID (or UUID)
#[derive(Copy, Clone, Eq, Hash, PartialEq)]
pub struct Guid {
    bytes: [u8; 16],
}

/// Same order as `System.Guid.CompareTo`, which compares the fields of the GUID
/// (little-endian `uint`, `ushort`, `ushort` and then 8 bytes) instead of raw bytes.
impl Ord for Guid {
    fn cmp(&self, other: &Self) -> Ordering {
        fn fields(guid: &Guid) -> (u32, u16, u16, [u8; 8]) {
            let b = &guid.bytes;
            (
                u32::from_le_bytes(b[0..4].try_into().unwrap()),
                u16::from_le_bytes(b[4..6].try_into().unwrap()),
                u16::from_le_bytes(b[6..8].try_into().unwrap()),
                b[8..16].try_into().unwrap(),
            )
        }
        fields(self).cmp(&fields(other))
    }
}

impl PartialOrd for Guid {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Guid {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Guid {
        let mut bytes = rand::random::<[u8; 16]>();
        bytes[6] = bytes[6] & 0x0F | 0x40;
        bytes[8] = bytes[8] & 0x3F | 0x80;
        Guid::from_bytes(bytes)
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Guid {
        Guid { bytes }
    }

    pub fn as_bytes(&self) -> &[u8; 16] {
        &self.bytes
    }
}

impl Guid {
    const SIZE: usize = 16 + 4 + 1;

    /// Returns the size of serialized value.
    ///
    /// This doesn't include tag or name of key.
    pub fn get_serialized_value_len(&self) -> usize {
        Self::SIZE
    }

    /// Writes the value to the BsonWriter
    pub fn write_value<W: BsonWriter>(&self, w: &mut W) -> Result<(), W::Error> {
        let len =
            i32::try_from(self.bytes.len()).map_err(|_| W::when_too_large(self.bytes.len()))?;

        let mut buffer = [0u8; Self::SIZE];

        *<&mut [u8; 4]>::try_from(&mut buffer[0..][..4]).unwrap() = len.to_le_bytes();
        buffer[4] = 4;
        *<&mut [u8; 16]>::try_from(&mut buffer[5..][..16]).unwrap() = self.bytes;

        w.write_bytes(buffer.as_ref())
    }
}

impl Debug for Guid {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Guid")
            .field(&hex::encode(self.bytes))
            .finish()
    }
}

#[test]
fn order_same_as_dotnet() {
    let guid = |index: usize| {
        let mut bytes = [0u8; 16];
        bytes[index] = 1;
        Guid::from_bytes(bytes)
    };
    // the first field is a little-endian uint, so byte 3 is more significant than byte 0
    assert!(guid(0) < guid(3));
    assert!(guid(4) < guid(5));
    assert!(guid(6) < guid(7));
    // bytes after the third field are compared in order
    assert!(guid(15) < guid(8));
}
