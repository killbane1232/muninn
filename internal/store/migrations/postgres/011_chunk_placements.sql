LOCK TABLE chunks IN ACCESS EXCLUSIVE MODE;
-- Keep the longest lease and all receipts from previous duplicate writes.
CREATE TEMP TABLE muninn_chunk_placements AS
SELECT file_id, chunk_index, expected_hash, sender_id, recipient_id, holder_peer_id,
       MAX(persist) OVER placement AS persist,
       MAX(confirmed) OVER placement AS confirmed,
       MAX(readed) OVER placement AS readed,
       created_at, MAX(updated_at) OVER placement AS updated_at, ttl,
       ROW_NUMBER() OVER (placement ORDER BY
           CASE WHEN persist = 1 AND ttl <= 0 THEN 1 ELSE 0 END DESC,
           created_at + ttl DESC, created_at DESC) AS position_in_group
FROM chunks
WINDOW placement AS (PARTITION BY file_id, chunk_index, holder_peer_id, expected_hash, sender_id, recipient_id);

DELETE FROM chunks;
INSERT INTO chunks (file_id, chunk_index, expected_hash, sender_id, recipient_id, holder_peer_id,
                    persist, confirmed, readed, created_at, updated_at, ttl)
SELECT file_id, chunk_index, expected_hash, sender_id, recipient_id, holder_peer_id,
       persist, confirmed, readed, created_at, updated_at, ttl
FROM muninn_chunk_placements WHERE position_in_group = 1;
DROP TABLE muninn_chunk_placements;

CREATE UNIQUE INDEX chunks_placement ON chunks
    (file_id, chunk_index, holder_peer_id, expected_hash, sender_id, recipient_id);
CREATE INDEX chunks_recipient_updates ON chunks (recipient_id, updated_at);

CREATE TABLE chunk_reports (
    file_id TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    source_peer_id TEXT NOT NULL,
    reporter_id TEXT NOT NULL,
    reported_hash TEXT NOT NULL,
    PRIMARY KEY (file_id, chunk_index, source_peer_id, reporter_id, reported_hash)
);
