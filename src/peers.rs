use crate::{database::Store, model::*};
use sqlx::{query, AnyConnection};
use std::result::Result as StdResult;

macro_rules! active {
    ($clause:literal) => {
        concat!(
            "SELECT * FROM peers WHERE last_seen +
            CASE WHEN ttl_seconds > 0 THEN ttl_seconds ELSE 300 END > $1 ",
            $clause
        )
    };
}

impl Store {
    pub async fn register(&self, remote: &str, request: Registration) -> Result<()> {
        request.authorize(remote)?;
        let ttl = if request.ttl_seconds <= 0 {
            300
        } else {
            request.ttl_seconds
        };
        let login = request.login.trim();
        let sig = request.signature_key.trim();
        // Keep the key check and update atomic even when two devices submit a group at once.
        let result=query("INSERT INTO peers(id,key,login,encryption_key,signature_key,last_seen,ttl_seconds,peer_flag,is_fake)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT(id) DO UPDATE SET
                key=COALESCE(NULLIF(excluded.login,''),peers.login) || ':' || excluded.signature_key,
                login=COALESCE(NULLIF(excluded.login,''),peers.login),
                encryption_key=COALESCE(NULLIF(excluded.encryption_key,''),peers.encryption_key),
                signature_key=excluded.signature_key,last_seen=excluded.last_seen,ttl_seconds=excluded.ttl_seconds,
                peer_flag=COALESCE(NULLIF(excluded.peer_flag,''),peers.peer_flag),
                is_fake=CASE WHEN $10=1 THEN excluded.is_fake ELSE peers.is_fake END
            WHERE peers.signature_key='' OR peers.signature_key=excluded.signature_key")
            .bind(&request.id).bind(format!("{login}:{sig}")).bind(login).bind(request.encryption_key.trim())
            .bind(sig).bind(now()).bind(ttl).bind(&request.peer_flag).bind(i32::from(request.fake.unwrap_or_default()))
            .bind(i32::from(request.fake.is_some())).execute(&self.db).await?;
        if result.rows_affected() == 0 {
            return Err(FORBIDDEN);
        }
        Ok(())
    }

    pub async fn heartbeat(&self, id: &str, ttl: i32) -> Result<Peer> {
        if ttl < 0 {
            return Err(Error(400, "invalid ttl_seconds"));
        }
        let row = query(
            "UPDATE peers SET last_seen=$1,ttl_seconds=CASE WHEN $2>0 THEN $2 ELSE ttl_seconds END
                   WHERE id=$3 RETURNING *",
        )
        .bind(now())
        .bind(ttl)
        .bind(id)
        .fetch_optional(&self.db)
        .await?
        .ok_or(ABSENT)?;
        Peer::from_row(row)
    }

    pub async fn delete(&self, id: &str) -> Result<()> {
        let n = query("DELETE FROM peers WHERE id=$1")
            .bind(id)
            .execute(&self.db)
            .await?
            .rows_affected();
        if n == 0 {
            Err(ABSENT)
        } else {
            Ok(())
        }
    }

    pub async fn peer(&self, id: &str) -> Result<Peer> {
        let row = query(active!("AND id=$2"))
            .bind(now())
            .bind(id)
            .fetch_optional(&self.db)
            .await?
            .ok_or(ABSENT)?;
        Peer::from_row(row)
    }

    pub async fn by_key(&self, login: &str, sig: &str) -> Result<Vec<Peer>> {
        if login.trim().is_empty() || sig.trim().is_empty() {
            return Err(Error(400, "invalid key"));
        }
        let rows = query(active!(
            "AND login=$2 AND signature_key=$3 ORDER BY last_seen DESC,id"
        ))
        .bind(now())
        .bind(login.trim())
        .bind(sig.trim())
        .fetch_all(&self.db)
        .await?;
        if rows.is_empty() {
            return Err(ABSENT);
        }
        rows.into_iter().map(Peer::from_row).collect()
    }

    pub async fn list(&self, best: Option<(i64, bool)>) -> Result<Vec<Peer>> {
        let q = if let Some((n, thick)) = best {
            query(active!("AND is_fake=0 AND ($2=0 OR peer_flag IN ('thick','very_thick'))
                ORDER BY CASE peer_flag
                    WHEN 'very_thick' THEN CAST(quality_score AS NUMERIC)*quality_score*quality_score
                    WHEN 'thick' THEN CAST(quality_score AS NUMERIC)*quality_score*
                        CASE WHEN quality_score<0 THEN -1 ELSE 1 END
                    ELSE quality_score END DESC, id LIMIT $3"))
                .bind(now()).bind(i32::from(thick)).bind(n)
        } else {
            query(active!("AND is_fake=0 ORDER BY id")).bind(now())
        };
        q.fetch_all(&self.db)
            .await?
            .into_iter()
            .map(Peer::from_row)
            .collect()
    }
}

// Update every device of the sender on a receipt, but only the reported source for a holder report.
pub async fn adjust(conn: &mut AnyConnection, id: &str, by_key: bool, delta: i32) -> Result<Peer> {
    let rows = query(
        "UPDATE peers SET quality_score=quality_score+$1,
        quality_valid=quality_valid+$2,quality_invalid=quality_invalid+$3
        WHERE (($4=1 AND key=$5) OR ($4=0 AND id=$5)) AND last_seen+
        CASE WHEN ttl_seconds>0 THEN ttl_seconds ELSE 300 END > $6 RETURNING *",
    )
    .bind(delta)
    .bind(i32::from(delta > 0))
    .bind(i32::from(delta < 0))
    .bind(i32::from(by_key))
    .bind(id)
    .bind(now())
    .fetch_all(conn)
    .await?;
    rows.into_iter()
        .map(Peer::from_row)
        .collect::<StdResult<Vec<_>, _>>()?
        .into_iter()
        .min_by(|a, b| a.id.cmp(&b.id))
        .ok_or(ABSENT)
}
