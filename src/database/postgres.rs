//! SQLx Any accepts only URLs. Translate the single-server keyword DSNs used
//! by old pgx installations without interpolating any value into a URL or SQL.
use anyhow::{bail, ensure, Context, Result};
use std::borrow::Cow;
use std::collections::BTreeMap;

pub(crate) fn connection_url(dsn: &str) -> Result<Cow<'_, str>> {
    if dsn.is_empty() {
        return Ok(Cow::Borrowed(
            "postgres://localhost:5432/muninn?sslmode=disable",
        ));
    }
    let mut input = dsn.trim_start();
    if input.starts_with("postgres://") || input.starts_with("postgresql://") {
        return Ok(Cow::Borrowed(input));
    }
    let mut fields = BTreeMap::new();
    while !input.is_empty() {
        let (key, tail) = input
            .split_once('=')
            .context("expected PostgreSQL key=value")?;
        let key = key.trim_end();
        // SQLx otherwise warns and silently ignores unknown parameters.
        ensure!(
            matches!(
                key,
                "host"
                    | "hostaddr"
                    | "port"
                    | "user"
                    | "password"
                    | "dbname"
                    | "application_name"
                    | "options"
                    | "sslmode"
                    | "sslrootcert"
                    | "sslcert"
                    | "sslkey"
            ),
            "unsupported PostgreSQL keyword"
        );
        let (value, rest) = read_value(tail.trim_start())?;
        ensure!(!value.contains('\0'), "invalid PostgreSQL value");
        if matches!(key, "host" | "hostaddr" | "port") {
            ensure!(!value.contains(','), "PostgreSQL requires a single server");
        }
        ensure!(
            fields.insert(key, value).is_none(),
            "duplicate PostgreSQL keyword"
        );
        input = rest.trim_start();
    }
    ensure!(!fields.is_empty(), "expected PostgreSQL URL or key=value");
    if let Some(mode) = fields.get("sslmode") {
        let normalized = mode.to_ascii_lowercase();
        let mode = match normalized.as_str() {
            // pgx verifies the CA for require with an explicit root. SQLx's
            // require only requires encryption, so select verify-ca explicitly.
            "require" if fields.get("sslrootcert").is_some_and(|s| !s.is_empty()) => "verify-ca",
            "require" | "verify-ca" | "verify-full" | "disable" | "prefer" => &normalized,
            // SQLx treats "allow" as "disable". Never silently downgrade it.
            _ => bail!("unsupported PostgreSQL sslmode"),
        };
        fields.insert("sslmode", mode.to_owned());
    }
    let mut url = url::Url::parse("postgres:///")?;
    url.query_pairs_mut().extend_pairs(fields);
    Ok(Cow::Owned(url.into()))
}

/// libpq keyword syntax uses optional single quotes and backslash escapes
/// both inside and outside them. Don't put DSN fragments in diagnostics.
fn read_value(input: &str) -> Result<(String, &str)> {
    let quoted = input.starts_with('\'');
    let mut chars = input[usize::from(quoted)..].chars();
    let mut value = String::new();
    while let Some(c) = chars.next() {
        match c {
            '\\' => value.push(chars.next().context("dangling PostgreSQL escape")?),
            '\'' if quoted => {
                let rest = chars.as_str();
                ensure!(
                    rest.is_empty() || rest.starts_with(char::is_whitespace),
                    "missing separator after PostgreSQL quoted value"
                );
                return Ok((value, rest));
            }
            c if !quoted && c.is_whitespace() => return Ok((value, chars.as_str())),
            c => value.push(c),
        }
    }
    ensure!(!quoted, "unclosed PostgreSQL quote");
    Ok((value, ""))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(input: &str) -> Result<BTreeMap<String, String>> {
        let url = url::Url::parse(&connection_url(input)?)?;
        assert_eq!(url.scheme(), "postgres");
        Ok(url.query_pairs().into_owned().collect())
    }

    #[test]
    fn old_keyword_dsn_escapes_password_and_preserves_tls() -> Result<()> {
        let fields = pairs(
            r" host = db.example port=5433 user='a b' dbname=chat\ room
               password='pa\'ss\\+&sslmode=disable#%?' sslmode=verify-full
               sslrootcert='/ca file.pem' sslcert=app.crt sslkey=app.key
               application_name=Muninn\ worker options='-c search_path=test' ",
        )?;
        assert_eq!(fields["host"], "db.example");
        assert_eq!(fields["port"], "5433");
        assert_eq!(fields["user"], "a b");
        assert_eq!(fields["dbname"], "chat room");
        assert_eq!(fields["password"], r"pa'ss\+&sslmode=disable#%?");
        assert_eq!(fields["sslmode"], "verify-full");
        assert_eq!(fields["sslrootcert"], "/ca file.pem");
        assert_eq!(fields["sslcert"], "app.crt");
        assert_eq!(fields["sslkey"], "app.key");
        assert_eq!(fields["application_name"], "Muninn worker");
        assert_eq!(fields["options"], "-c search_path=test");
        Ok(())
    }

    #[test]
    fn default_url_socket_and_certificate_modes() -> Result<()> {
        let compose = "postgres://db:5432/muninn?sslmode=disable";
        assert_eq!(connection_url(compose)?, compose);
        assert!(connection_url("")?.contains("localhost:5432/muninn"));
        let socket = pairs("host=/var/run/postgresql user=demo password='' dbname=muninn")?;
        assert_eq!(socket["password"], "");
        assert_eq!(socket["host"], "/var/run/postgresql");
        assert!(!socket.contains_key("sslmode"));
        for mode in ["require", "verify-ca", "verify-full", "prefer", "disable"] {
            assert_eq!(pairs(&format!("host=db sslmode={mode}"))?["sslmode"], mode);
        }
        assert_eq!(
            pairs("host=db sslmode=require sslrootcert=/ca.pem")?["sslmode"],
            "verify-ca"
        );
        Ok(())
    }

    #[test]
    fn rejects_bad_keywords_and_never_echoes_credentials() {
        for bad in [
            "  ",
            "sqlite://other",
            "host=a,b",
            "sslmode=allow",
            "sslmode=bad",
            "sslmode=verify-full sslmode=disable",
            "sslpassword=private",
            "host=x trailing",
            "password='private",
            "password='private'host=db",
            "password=private\\",
        ] {
            let error = connection_url(bad).unwrap_err();
            assert!(!format!("{error:#}").contains("private"));
        }
    }
}
