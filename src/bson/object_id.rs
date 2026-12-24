use std::cmp::Ordering;
use std::fmt::{Debug, Formatter};
use std::sync::LazyLock;
use std::sync::atomic::AtomicU32;

/// Represents ObjectId
#[derive(Clone, Copy, Hash, PartialEq, Eq)]
pub struct ObjectId {
    bytes: [u8; 12],
}

/// Same order as `ObjectId.CompareTo` in C# LiteDB, which compares the timestamp as `int` and the pid as `short`.
impl Ord for ObjectId {
    fn cmp(&self, other: &Self) -> Ordering {
        fn fields(id: &ObjectId) -> (i32, u32, i16, u32) {
            let b = &id.bytes;
            (
                i32::from_be_bytes(b[0..4].try_into().unwrap()),
                u32::from_be_bytes([0, b[4], b[5], b[6]]),
                i16::from_be_bytes([b[7], b[8]]),
                u32::from_be_bytes([0, b[9], b[10], b[11]]),
            )
        }
        fields(self).cmp(&fields(other))
    }
}

impl PartialOrd for ObjectId {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl ObjectId {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        static INCREMENT: AtomicU32 = AtomicU32::new(0);
        static MACHINE: LazyLock<u32> = LazyLock::new(|| rand::random::<u32>() & 0xFFFFFF);

        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let increment = INCREMENT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let machine = *MACHINE;
        let pid = std::process::id();

        let mut bytes = [0; 12];
        bytes[0..4].clone_from_slice(&((timestamp & 0xFFFFFFFF) as u32).to_be_bytes());
        bytes[4..7].clone_from_slice(&machine.to_be_bytes()[1..4]);
        bytes[7..9].clone_from_slice(&pid.to_be_bytes()[2..4]);
        bytes[9..12].clone_from_slice(&increment.to_be_bytes()[1..4]);

        Self::from_bytes(bytes)
    }

    pub fn from_bytes(bytes: [u8; 12]) -> Self {
        ObjectId { bytes }
    }

    pub fn as_bytes(&self) -> &[u8; 12] {
        &self.bytes
    }

    pub fn unix_timestamp(&self) -> u32 {
        u32::from_be_bytes(self.bytes[0..4].try_into().unwrap())
    }
}

impl Debug for ObjectId {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        f.debug_tuple("ObjectId")
            .field(&hex::encode(self.bytes))
            .finish()
    }
}

#[test]
fn order_same_as_csharp() {
    let id = |hex: &str| ObjectId::from_bytes(hex::decode(hex).unwrap().try_into().unwrap());
    // timestamp is a signed int
    assert!(id("800000000000000000000000") < id("7fffffff0000000000000000"));
    // pid is a signed short
    assert!(id("000000000000008000000000") < id("000000000000007fff000000"));
    assert!(id("000000000000000000000001") < id("000000000000000001000000"));
}
