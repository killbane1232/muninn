-- Start a full 365-day lease at migration time, preserving the inbox cursor.
UPDATE chunks
SET created_at = unixepoch(), ttl = 31536000
WHERE ttl IS NULL OR ttl <= 0;
