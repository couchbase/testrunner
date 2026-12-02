function n1qlWithRetry(statement, params) {
    for (var attempt = 1; attempt <= 5; attempt++) {
        try {
            N1QL(statement, params);
            return;
        } catch (e) {
            if (JSON.stringify(e).indexOf("Duplicate Key") !== -1) return;
            log("Attempt " + attempt + " failed: " + statement, e);
        }
    }
}

function OnUpdate(doc, meta) {
    n1qlWithRetry("INSERT INTO dst_bucket.scope_1.coll_4 (KEY, VALUE) VALUES ($1, 'Hello World')", [meta.id]);
}

function OnDelete(meta, options) {
    n1qlWithRetry("DELETE FROM dst_bucket.scope_1.coll_4 WHERE META().id = $1", [meta.id]);
}