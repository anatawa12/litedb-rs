use vrc_get_litedb::bson;
use vrc_get_litedb::expression::BsonExpression;
use vrc_get_litedb::file_io::{BsonAutoId, LiteDBFile, Order};

#[test]
fn run_test() {
    let data = include_bytes!("vcc.liteDb");
    let mut engine = LiteDBFile::parse(data).unwrap();

    println!("collections: {:?}", engine.get_collection_names());

    engine.drop_collection("projects");

    println!(
        "collections after drop: {:?}",
        engine.get_collection_names()
    );

    let deleted = engine.delete(
        "unityVersions",
        &[bson::ObjectId::from_bytes(*b"\x66\x33\xbc\x66\x8a\x6a\x1d\x23\x2a\xb0\x13\x71").into()],
    );
    println!("deleted: {deleted}");

    engine
        .ensure_index(
            "unityVersions",
            "path",
            BsonExpression::create("Path").unwrap(),
            false,
        )
        .unwrap();

    engine
        .ensure_index(
            "unityVersions",
            "version",
            BsonExpression::create("Version").unwrap(),
            false,
        )
        .unwrap();

    engine.drop_index("unityVersions", "Version");

    engine.insert("unityVersions", {
        let mut doc = bson::Document::new();

        doc.insert("Path", "/Applications/Unity/Hub/Editor/2022.3.49f1_arm64/Unity.app/Contents/MacOS/Unity");
        doc.insert("Version", "2022.3.49f1");
        doc.insert("LoadedFromHub", false);

        vec![doc]
    }, BsonAutoId::ObjectId).unwrap();

    let updated = engine
        .update("unityVersions", {
            let mut doc = bson::Document::new();

            doc.insert(
                "_id",
                bson::ObjectId::from_bytes(
                    hex::decode("668e1f8a7a74cbd413470ad2")
                        .unwrap()
                        .try_into()
                        .unwrap(),
                ),
            );
            doc.insert(
                "Path",
                "/Applications/Unity/Hub/Editor/2022.3.6f1/Unity.app/Contents/MacOS/Unity",
            );
            doc.insert("Version", "2022.3.6f1");
            doc.insert("LoadedFromHub", false);

            vec![doc]
        })
        .unwrap();

    println!("updated {updated}");

    let inserted = engine.upsert("unityVersions", {
        let mut doc1 = bson::Document::new();

        doc1.insert("Path", "/Applications/Unity/Hub/Editor/6000.0.0b12-x86_64/Unity.app/Contents/MacOS/Unity");
        doc1.insert("Version", "6000.0.0b12");
        doc1.insert("LoadedFromHub", false);


        let mut doc2 = bson::Document::new();

        doc2.insert(
            "_id",
            bson::ObjectId::from_bytes(
                hex::decode("66475280c17fa4fe9f23dd15")
                    .unwrap()
                    .try_into()
                    .unwrap(),
            ),
        );
        doc2.insert(
            "Path",
            "/Applications/Unity/Hub/Editor/6000.0.0b12/Unity.app/Contents/MacOS/Unity",
        );
        doc2.insert("Version", "6000.0.0b12");
        doc2.insert("LoadedFromHub", false);

        vec![doc1, doc2]
    }, BsonAutoId::ObjectId).unwrap();

    println!("upsert  {inserted}");

    println!("get all unityVersions: ");

    engine.get_all("unityVersions").for_each(|doc| {
        println!("version: {:?}", doc.get("version"));
        println!("LoadedFromHub: {:?}", doc.get("LoadedFromHub"));
        println!("Path: {:?}", doc.get("Path"));
        println!();
    });

    println!("find by version: ");

    engine
        .get_by_index(
            "unityVersions",
            "version",
            &"2022.3.49f1".to_string().into(),
        )
        .for_each(|doc| {
            println!("version: {:?}", doc.get("version"));
            println!("LoadedFromHub: {:?}", doc.get("LoadedFromHub"));
            println!("Path: {:?}", doc.get("Path"));
            println!();
        });

    println!("find by version range: ");

    engine
        .get_range_indexed(
            "unityVersions",
            "version",
            &"2022".to_string().into(),
            &"2023".to_string().into(),
            Order::Descending,
        )
        .for_each(|doc| {
            println!("version: {:?}", doc.get("version"));
            println!("LoadedFromHub: {:?}", doc.get("LoadedFromHub"));
            println!("Path: {:?}", doc.get("Path"));
            println!();
        });

    /*
    engine.checkpoint().await.unwrap();

    engine.dispose().await.unwrap();
     */

    if cfg!(not(miri)) {
        std::fs::write("./tests/vcc.test.liteDb", engine.serialize()).unwrap();
    }

    LiteDBFile::parse(&engine.serialize()).unwrap();
}

#[test]
fn new_file() {
    let mut litedb = LiteDBFile::new();

    litedb
        .ensure_index(
            "projects",
            "Path",
            BsonExpression::create("$.Path").unwrap(),
            false, // why? but upstream does so
        )
        .expect("index is do");
}

fn padded_doc(id: i32, size: usize) -> bson::Document {
    let mut doc = bson::Document::new();
    doc.insert("_id", id);
    doc.insert("Pad", "x".repeat(size));
    doc
}

#[test]
fn zeroed_pages() {
    const PAGE_SIZE: usize = 8192;

    let mut litedb = LiteDBFile::new();
    let docs = (0..3).map(|i| padded_doc(i, 300)).collect();
    litedb.insert("docs", docs, BsonAutoId::ObjectId).unwrap();
    let mut data = litedb.serialize();
    data.extend([0; PAGE_SIZE * 2]);

    let parsed = LiteDBFile::parse(&data).unwrap();
    assert_eq!(parsed.get_all("docs").count(), 3);

    // the header page must not be zeroed
    data[..PAGE_SIZE].fill(0);
    assert!(LiteDBFile::parse(&data).is_err());
}

#[test]
fn small_documents_share_data_pages() {
    let mut litedb = LiteDBFile::new();
    let docs = (0..200).map(|i| padded_doc(i, 300)).collect();
    litedb.insert("docs", docs, BsonAutoId::ObjectId).unwrap();

    let pages = litedb.serialize().len() / 8192;
    assert!(pages < 30, "200 small documents used {pages} pages");
}

#[test]
fn mixed_document_sizes() {
    let sizes = [1000, 7500, 20000, 30, 7000, 5000, 8200, 100, 16000, 3000];
    let mut litedb = LiteDBFile::new();
    let docs = (0..).zip(sizes).map(|(i, s)| padded_doc(i, s)).collect();
    litedb.insert("docs", docs, BsonAutoId::ObjectId).unwrap();

    let parsed = LiteDBFile::parse(&litedb.serialize()).unwrap();
    assert_eq!(parsed.get_all("docs").count(), sizes.len());
}

#[test]
fn guid_and_binary_index_keys() {
    let guid = bson::Value::Guid(bson::Guid::new());
    let binary = bson::Value::Binary(bson::Binary::new(vec![1, 2, 3]));

    let mut litedb = LiteDBFile::new();
    let docs = [&guid, &binary]
        .into_iter()
        .map(|key| {
            let mut doc = bson::Document::new();
            doc.insert("K", key.clone());
            doc
        })
        .collect();
    litedb.insert("docs", docs, BsonAutoId::Guid).unwrap();
    litedb
        .ensure_index("docs", "K", BsonExpression::create("$.K").unwrap(), false)
        .unwrap();

    let parsed = LiteDBFile::parse(&litedb.serialize()).unwrap();
    for key in [&guid, &binary] {
        assert_eq!(parsed.get_by_index("docs", "K", key).count(), 1, "{key:?}");
    }
}

#[test]
fn apply_log() {
    const PAGE_SIZE: usize = 8192;
    const P_TRANSACTION_ID: usize = 14;
    const P_IS_CONFIRMED: usize = 18;

    let mut litedb = LiteDBFile::new();
    let docs = (0..3).map(|i| padded_doc(i, 300)).collect();
    litedb.insert("docs", docs, BsonAutoId::ObjectId).unwrap();
    let before = litedb.serialize();

    let docs = (3..100).map(|i| padded_doc(i, 300)).collect();
    litedb.insert("docs", docs, BsonAutoId::ObjectId).unwrap();
    let after = litedb.serialize();

    let log_page = |page: &[u8], transaction: u32, confirmed: bool| {
        let mut page = page.to_vec();
        page[P_TRANSACTION_ID..][..4].copy_from_slice(&transaction.to_le_bytes());
        page[P_IS_CONFIRMED] = confirmed as u8;
        page
    };

    // a committed transaction with every page of `after`, then an uncommitted one that breaks the header
    let pages = after.chunks(PAGE_SIZE).collect::<Vec<_>>();
    let mut log = vec![];
    for (i, page) in pages.iter().enumerate() {
        log.extend(log_page(page, 7, i == pages.len() - 1));
    }
    log.extend(log_page(&[0xff; PAGE_SIZE], 8, false));
    log.extend([0; PAGE_SIZE]); // blank pages are skipped

    // applying the log again changes nothing, so it is safe to leave the log after writing the applied data file
    let applied = LiteDBFile::apply_log(&before, &log).unwrap();
    assert_eq!(LiteDBFile::apply_log(&applied, &log).unwrap(), applied);

    let parsed = LiteDBFile::parse(&applied).unwrap();
    assert_eq!(parsed.get_all("docs").count(), 100);

    let applied = LiteDBFile::apply_log(&before, &[]).unwrap();
    assert_eq!(
        LiteDBFile::parse(&applied).unwrap().get_all("docs").count(),
        3
    );
}
