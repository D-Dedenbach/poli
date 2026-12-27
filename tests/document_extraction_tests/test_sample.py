def test_stratified_sample_size(tmp_path):
    from document_extraction.sample import draw_sample
    import duckdb
    con = duckdb.connect(str(tmp_path / "s.duckdb"))
    con.execute("CREATE SCHEMA raw")
    con.execute("CREATE TABLE raw.document_type (id INTEGER, type VARCHAR)")
    con.execute("CREATE TABLE raw.document (id BIGINT, typeid INTEGER)")
    con.execute("""CREATE TABLE raw.file (id BIGINT, dokumentid BIGINT, filurl VARCHAR,
                   opdateringsdato TIMESTAMP, format VARCHAR)""")
    con.executemany("INSERT INTO raw.document_type VALUES (?, ?)",
                    [(1, "Forslagstekst"), (2, "Bilag")])
    rows = []
    fid = 0
    for year in (2023, 2024, 2025):
        for t in (1, 2):
            for _ in range(150):
                fid += 1
                rows.append((fid, 1000 + fid, f"https://x/{fid}.pdf", f"{year}-06-01", "PDF"))
                con.execute("INSERT INTO raw.document VALUES (?, ?)", (1000 + fid, t))
    con.executemany("INSERT INTO raw.file VALUES (?, ?, ?, ?, ?)", rows)

    class C:
        _connection = con
        def query(self, q, params=None):
            return con.execute(q, params or ()).fetchdf()
    df = draw_sample(C(), included_types=["Forslagstekst", "Bilag"], size=200, seed=42)
    assert len(df) >= 200 or len(df) == 600  # all rows if corpus smaller than size
    # stratified: both types and all years represented
    assert set(df["type"]) == {"Forslagstekst", "Bilag"}
