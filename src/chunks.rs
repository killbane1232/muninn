use crate::{database::Store, model::*, peers::adjust};
use serde_json::{json, Value};
use sqlx::{query, Row};
use std::collections::{BTreeSet, HashMap};

impl Store {
    pub async fn place(
        &self,
        remote: &str,
        file: &str,
        mut batch: Vec<Placement>,
    ) -> Result<BTreeSet<String>> {
        let file = file.trim();
        if file.is_empty() || batch.is_empty() {
            return Err(INVALID);
        }
        let mut online = HashMap::new();
        let mut changed = BTreeSet::new();
        // Validate every signature before reserving the SQLite writer.
        for e in &mut batch {
            e.normalize()?;
            let (login, public) = account(&e.sender_id)?;
            if !online.contains_key(&e.sender_id) {
                let found = match self.by_key(login, public).await {
                    Ok(_) => true,
                    Err(Error(404, _)) => false,
                    Err(e) => return Err(e),
                };
                online.insert(e.sender_id.clone(), found);
            }
            if !online[&e.sender_id] && !(e.persist && e.peer_id == remote) {
                return Err(ABSENT);
            }
            verify(
                public,
                &e.signature,
                format!("muninn/expected/v1\n{file}\n{}\n{}", e.chunk_index, e.hash),
            )?;
            if !e.recipient_id.is_empty() {
                changed.insert(e.recipient_id.clone());
            }
        }
        // Acquire unique placement locks in a stable order across concurrent Postgres writers.
        batch.sort_by(|a, b| {
            (
                a.chunk_index,
                &a.peer_id,
                &a.hash,
                &a.sender_id,
                &a.recipient_id,
            )
                .cmp(&(
                    b.chunk_index,
                    &b.peer_id,
                    &b.hash,
                    &b.sender_id,
                    &b.recipient_id,
                ))
        });
        let mut tx = self.write().await?;
        let ts = now();
        for e in batch {
            if !online[&e.sender_id] {
                // An offline sender can only authorize renewal of a still live, persistent copy.
                // UPDATE (never INSERT) avoids recreating a placement concurrently removed by purge.
                let n = query(
                    "UPDATE chunks SET
                  created_at=CASE WHEN ttl<>$1 AND $2+$1>created_at+ttl THEN $2 ELSE created_at END,
                  updated_at=CASE WHEN ttl<>$1 AND $2+$1>created_at+ttl THEN $2 ELSE updated_at END,
                  ttl=CASE WHEN ttl<>$1 AND $2+$1>created_at+ttl THEN $1 ELSE ttl END
                  WHERE file_id=$3 AND chunk_index=$4 AND expected_hash=$5 AND sender_id=$6
                   AND recipient_id=$7 AND holder_peer_id=$8 AND persist=1 AND created_at+ttl>$2",
                )
                .bind(e.ttl)
                .bind(ts)
                .bind(file)
                .bind(e.chunk_index)
                .bind(&e.hash)
                .bind(&e.sender_id)
                .bind(&e.recipient_id)
                .bind(&e.peer_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
                if n == 0 {
                    return Err(ABSENT);
                }
            } else {
                query("INSERT INTO chunks (file_id,chunk_index,expected_hash,sender_id,recipient_id,holder_peer_id,
                        persist,created_at,updated_at,ttl) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$8,$9)
                  ON CONFLICT(file_id,chunk_index,holder_peer_id,expected_hash,sender_id,recipient_id)
                  DO UPDATE SET created_at=excluded.created_at, updated_at=excluded.updated_at,
                    ttl=excluded.ttl,persist=excluded.persist
                  WHERE chunks.created_at+chunks.ttl<=excluded.created_at
                     OR ($10=1 AND chunks.persist=1 AND excluded.persist=1 AND chunks.ttl<>excluded.ttl
                         AND excluded.created_at+excluded.ttl>chunks.created_at+chunks.ttl)")
                  .bind(file).bind(e.chunk_index).bind(&e.hash).bind(&e.sender_id).bind(&e.recipient_id)
                  .bind(&e.peer_id).bind(i32::from(e.persist)).bind(ts).bind(e.ttl)
                  .bind(i32::from(e.peer_id==remote)).execute(&mut *tx).await?;
            }
        }
        tx.commit().await?;
        Ok(changed)
    }

    pub async fn chunks(&self, key: &str, from: Option<i64>) -> Result<Vec<Chunk>> {
        let key = key.trim();
        if key.is_empty() {
            return Err(INVALID);
        }
        let q = if let Some(date) = from {
            query("SELECT * FROM chunks WHERE created_at+ttl>$1 AND recipient_id=$2 AND updated_at>=$3")
                .bind(now()).bind(key).bind(date)
        } else {
            query("SELECT * FROM chunks WHERE created_at+ttl>$1 AND file_id=$2")
                .bind(now())
                .bind(key)
        };
        q.fetch_all(&self.db)
            .await?
            .into_iter()
            .map(Chunk::from_row)
            .collect()
    }

    pub async fn report(&self, remote: &str, source: &str, mut r: Receipt) -> Result<Value> {
        if remote != r.reporter_id {
            return Err(FORBIDDEN);
        }
        r.validate()?;
        let signer = self.peer(remote).await?;
        verify(
            &signer.signature_key,
            &r.signature,
            format!(
                "muninn/reported/v1\n{}\n{}\n{}\n{source}",
                r.file_id, r.chunk_index, r.hash
            ),
        )?;
        let mut tx = self.write().await?;
        let row=query("SELECT expected_hash FROM chunks WHERE file_id=$1 AND chunk_index=$2
             AND holder_peer_id=$3 AND created_at+ttl>$4 ORDER BY (expected_hash=$5) DESC, expected_hash LIMIT 1")
            .bind(&r.file_id).bind(r.chunk_index).bind(remote).bind(now()).bind(&r.hash)
            .fetch_optional(&mut *tx).await?.ok_or(MISSING)?;
        let expected: String = row.try_get("expected_hash")?;
        let fresh=query("INSERT INTO chunk_reports(file_id,chunk_index,source_peer_id,reporter_id,reported_hash)
             VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING")
            .bind(&r.file_id).bind(r.chunk_index).bind(source).bind(remote).bind(&r.hash)
            .execute(&mut *tx).await?.rows_affected()>0;
        let valid = r.hash == expected;
        let delta = if !fresh {
            0
        } else if valid {
            1
        } else {
            -1
        };
        let peer = adjust(&mut tx, source, false, delta).await?;
        tx.commit().await?;
        Ok(
            json!({"peer":peer,"valid":valid,"delta":delta,"expected_hash":expected,"reported_hash":r.hash}),
        )
    }

    async fn verify_recipient(&self, r: &Receipt, payload: String) -> Result<()> {
        let (login, key) = account(r.recipient_id.trim())?;
        self.by_key(login, key).await?;
        verify(key, &r.signature, payload)
    }

    pub async fn confirm(&self, mut r: Receipt) -> Result<Value> {
        r.validate()?;
        self.verify_recipient(
            &r,
            format!(
                "muninn/confirmed/v1\n{}\n{}\n{}",
                r.file_id, r.chunk_index, r.hash
            ),
        )
        .await?;
        let mut tx = self.write().await?;
        let ts = now();
        let row=query("SELECT expected_hash,sender_id FROM chunks WHERE file_id=$1 AND chunk_index=$2
             AND recipient_id=$3 AND created_at+ttl>$4 ORDER BY (expected_hash=$5) DESC,expected_hash LIMIT 1")
             .bind(&r.file_id).bind(r.chunk_index).bind(r.recipient_id.trim()).bind(ts).bind(&r.hash)
             .fetch_optional(&mut *tx).await?.ok_or(MISSING)?;
        let expected: String = row.try_get("expected_hash")?;
        let sender: String = row.try_get("sender_id")?;
        let valid = expected == r.hash;
        let delta = if valid {
            let n = query(
                "UPDATE chunks SET confirmed=1,updated_at=$1 WHERE file_id=$2 AND chunk_index=$3
                 AND recipient_id=$4 AND confirmed=0 AND created_at+ttl>$1 AND expected_hash=$5",
            )
            .bind(ts)
            .bind(&r.file_id)
            .bind(r.chunk_index)
            .bind(r.recipient_id.trim())
            .bind(&r.hash)
            .execute(&mut *tx)
            .await?
            .rows_affected();
            i32::from(n > 0)
        } else {
            -1
        };
        let peer = adjust(&mut tx, &sender, true, delta).await?;
        tx.commit().await?;
        Ok(
            json!({"valid":valid,"expected_hash":expected,"confirmed_hash":r.hash,"delta":delta,"peer":peer}),
        )
    }

    pub async fn read(&self, r: Receipt) -> Result<Value> {
        let file = r.file_id.trim();
        if file.is_empty() || r.signature.trim().is_empty() {
            return Err(INVALID);
        }
        self.verify_recipient(&r, format!("muninn/read/v1\n{file}"))
            .await?;
        let result = query(
            "UPDATE chunks SET readed=1,updated_at=$1
            WHERE file_id=$2 AND recipient_id=$3 AND created_at+ttl>$1",
        )
        .bind(now())
        .bind(file)
        .bind(r.recipient_id.trim())
        .execute(&self.db)
        .await?;
        if result.rows_affected() == 0 {
            return Err(MISSING);
        }
        Ok(json!({"valid":true}))
    }
}
