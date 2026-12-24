//! Rust side of the C# LiteDB interoperability test driven by `tests/csharp`.

use std::path::Path;
use vrc_get_litedb::bson;
use vrc_get_litedb::expression::BsonExpression;
use vrc_get_litedb::file_io::{BsonAutoId, LiteDBFile};

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("generate") => generate(Path::new(&args[2])),
        Some("modify") => modify(
            Path::new(&args[2]),
            Path::new(&args[3]),
            args.get(4).map(Path::new),
        ),
        Some("apply-log") => {
            let data = std::fs::read(&args[2]).unwrap();
            let log = std::fs::read(&args[3]).unwrap();
            std::fs::write(&args[4], LiteDBFile::apply_log(&data, &log).unwrap()).unwrap();
        }
        Some("check") => check(Path::new(&args[2])),
        _ => {
            eprintln!(
                "usage: interop generate <dir> | modify <in> <out> [log] | apply-log <in> <log> <out> | check <file>"
            );
            std::process::exit(2);
        }
    }
}

fn project(id: i32, size: usize) -> bson::Document {
    let mut doc = bson::Document::new();
    doc.insert("_id", id);
    let owner = ["Alice", "bob", "Carol", "dave"][id as usize % 4];
    doc.insert(
        "Path",
        format!("C:\\Users\\{owner}\\Unity Projects\\My-Project_{id}"),
    );
    doc.insert("Pad", "x".repeat(size));
    doc
}

// Doubles here must be exact in binary: .NET 11 changed the double to decimal conversion C# LiteDB uses to compare
// numbers of different types, and we follow .NET 8, which VCC uses.
fn index_key_values() -> Vec<bson::Value> {
    let mut values: Vec<bson::Value> = vec![
        bson::Value::Null,
        1.into(),
        2i64.into(),
        1.5.into(),
        (-3).into(),
        3.0.into(),
        "".into(),
        "a".into(),
        "B".into(),
        "b".into(),
        "My-Project".into(),
        "my_project".into(),
        "MyProject2".into(),
        "\u{e4}".into(),
        "\u{E000}".into(),
        "\u{10000}".into(),
        bson::Value::Binary(bson::Binary::new(vec![1, 2, 3])),
        bson::Value::Binary(bson::Binary::new(vec![])),
        bson::ObjectId::from_bytes(*b"\x66\x33\xbc\x66\x8a\x6a\x1d\x23\x2a\xb0\x13\x71").into(),
        bson::ObjectId::from_bytes(*b"\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01").into(),
        bson::Guid::from_bytes(
            *b"\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\xff",
        )
        .into(),
        bson::Guid::from_bytes(
            *b"\xff\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01",
        )
        .into(),
        bson::DateTime::from_ymd(2024, 1, 1).unwrap().into(),
        bson::DateTime::from_ymd(1999, 12, 31).unwrap().into(),
        bson::DateTime::MIN.into(),
        bson::DateTime::MAX.into(),
        bson::DateTime::from_ymd(1601, 1, 1).unwrap().into(),
        bson::DateTime::from_ymd(1960, 1, 1).unwrap().into(),
        true.into(),
        false.into(),
    ];
    // C# LiteDB compares the timestamp and the pid of ObjectId as signed integers
    for hex in [
        "7fffffff0000000000000000",
        "800000000000000000000000",
        "ffffffff0000000000000000",
        "6633bc661234567fff000001",
        "6633bc661234568000000001",
        "6633bc66123456ffff000001",
    ] {
        let bytes: [u8; 12] = hex::decode(hex).unwrap().try_into().unwrap();
        values.push(bson::ObjectId::from_bytes(bytes).into());
    }
    // .NET compares GUIDs by little-endian fields, so the byte order and the field order differ here
    for field_start in [0, 4, 6] {
        for byte in [0, 1] {
            let mut bytes = [0u8; 16];
            bytes[field_start + byte] = 1;
            values.push(bson::Guid::from_bytes(bytes).into());
        }
    }
    let mut seed = 0x2545_f491_4f6c_dd1du64;
    for _ in 0..16 {
        let mut bytes = [0u8; 16];
        for chunk in bytes.chunks_mut(8) {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            chunk.copy_from_slice(&seed.to_le_bytes());
        }
        values.push(bson::Guid::from_bytes(bytes).into());
    }
    values
}

fn write(path: &Path, db: &LiteDBFile) {
    std::fs::write(path, db.serialize()).unwrap();
}

fn generate(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();

    for size in [50, 300, 1000, 3000] {
        let mut db = LiteDBFile::new();
        let docs = (0..200).map(|i| project(i, size)).collect();
        db.insert("projects", docs, BsonAutoId::ObjectId).unwrap();
        db.ensure_index(
            "projects",
            "Path",
            BsonExpression::create("$.Path").unwrap(),
            false,
        )
        .unwrap();
        write(&dir.join(format!("rust-size-{size}.db")), &db);
    }

    {
        let sizes = [
            1000, 7500, 20000, 30, 7000, 5000, 8200, 100, 16000, 3000, 40000, 8150,
        ];
        let mut db = LiteDBFile::new();
        let docs = (0..).zip(sizes).map(|(i, s)| project(i, s)).collect();
        db.insert("projects", docs, BsonAutoId::ObjectId).unwrap();
        db.ensure_index(
            "projects",
            "Path",
            BsonExpression::create("$.Path").unwrap(),
            false,
        )
        .unwrap();
        write(&dir.join("rust-mixed-sizes.db"), &db);
    }

    {
        let mut db = LiteDBFile::new();
        let docs = index_key_values()
            .into_iter()
            .enumerate()
            .map(|(i, key)| {
                let mut doc = project(i as i32, 10);
                doc.insert("K", key);
                doc
            })
            .collect();
        db.insert("projects", docs, BsonAutoId::ObjectId).unwrap();
        db.ensure_index(
            "projects",
            "K",
            BsonExpression::create("$.K").unwrap(),
            false,
        )
        .unwrap();
        db.ensure_index(
            "projects",
            "Path",
            BsonExpression::create("$.Path").unwrap(),
            false,
        )
        .unwrap();
        write(&dir.join("rust-index-keys.db"), &db);
    }

    {
        let mut db = LiteDBFile::new();
        let docs = index_key_values()
            .into_iter()
            .filter(|key| !matches!(key, bson::Value::Null | bson::Value::Boolean(_)))
            .map(|key| {
                let mut doc = bson::Document::new();
                doc.insert("_id", key);
                doc.insert("Pad", "id");
                doc
            })
            .collect();
        db.insert("ids", docs, BsonAutoId::ObjectId).unwrap();
        write(&dir.join("rust-id-keys.db"), &db);
    }
}

fn parse(input: &Path, log: Option<&Path>) -> LiteDBFile {
    let data = std::fs::read(input).unwrap();
    match log {
        Some(log) => {
            let data = LiteDBFile::apply_log(&data, &std::fs::read(log).unwrap()).unwrap();
            LiteDBFile::parse(&data).unwrap()
        }
        None => LiteDBFile::parse(&data).unwrap(),
    }
}

// Does what vrc-get does to the VCC database
fn modify(input: &Path, output: &Path, log: Option<&Path>) {
    let mut db = parse(input, log);
    db.drop_indexes_and_update_collation_if_collation_not_supported();
    db.ensure_index(
        "projects",
        "Path",
        BsonExpression::create("$.Path").unwrap(),
        false,
    )
    .unwrap();

    let existing: Vec<bson::Document> = db.get_all("projects").cloned().collect();

    let delete_ids: Vec<bson::Value> = existing
        .iter()
        .step_by(3)
        .map(|d| d.get("_id").clone())
        .collect();
    db.delete("projects", &delete_ids);

    let updated = existing
        .iter()
        .skip(1)
        .step_by(3)
        .map(|d| {
            let mut d = d.clone();
            d.insert(
                "Pad",
                "u".repeat(d.get("Pad").as_str().map_or(10, str::len) * 2 + 500),
            );
            d
        })
        .collect();
    db.update("projects", updated).unwrap();

    let inserted = (0..50).map(|i| {
        let mut doc = project(i, 200 * (i as usize % 7));
        doc.insert("_id", bson::ObjectId::new());
        doc
    });
    db.insert("projects", inserted.collect(), BsonAutoId::ObjectId)
        .unwrap();

    write(output, &db);
}

fn check(input: &Path) {
    let db = LiteDBFile::parse(&std::fs::read(input).unwrap()).unwrap();
    let mut failed = false;
    for name in db.get_collection_names() {
        let docs: Vec<&bson::Document> = db.get_all(&name).collect();
        for doc in &docs {
            let id = doc.get("_id");
            if db.get_by_index(&name, "_id", id).count() != 1 {
                eprintln!("{name}: _id {id:?} not found by index");
                failed = true;
            }
            let Some(path) = doc.try_get("Path").filter(|_| name == "projects") else {
                continue;
            };
            if !db
                .get_by_index(&name, "Path", path)
                .any(|d| d.get("_id") == id)
            {
                eprintln!("{name}: Path {path:?} not found by index");
                failed = true;
            }
        }
        println!("{name}\t{}", docs.len());
    }
    if failed {
        std::process::exit(1);
    }
}
