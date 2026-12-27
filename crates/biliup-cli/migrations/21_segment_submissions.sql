-- The workbench owns file lifetimes. A published part outlives its local video.
-- No cookies, login snapshots or signed streaming URLs belong in this journal.
CREATE TABLE segment_submissions (
    session_id       INTEGER PRIMARY KEY REFERENCES stream_sessions(id) ON DELETE CASCADE,
    streamer_id      INTEGER NOT NULL,
    template_id      INTEGER NOT NULL,
    broadcast_start  INTEGER,
    account_id       TEXT,
    aid              INTEGER UNIQUE CHECK (aid > 0),
    bvid             TEXT,
    confirmed_parts  INTEGER NOT NULL DEFAULT 0 CHECK (confirmed_parts >= 0),
    early_cleanup    INTEGER NOT NULL DEFAULT 0,
    finished         INTEGER NOT NULL DEFAULT 0,
    updated_at       INTEGER NOT NULL
);
CREATE INDEX idx_segment_submissions_room ON segment_submissions(streamer_id, broadcast_start);

CREATE TABLE segment_submission_parts (
    session_id    INTEGER NOT NULL REFERENCES segment_submissions(session_id) ON DELETE CASCADE,
    segment_id    INTEGER NOT NULL REFERENCES segments(id) ON DELETE CASCADE,
    part_no       INTEGER NOT NULL CHECK (part_no > 0),
    state         TEXT NOT NULL CHECK (state IN
                  ('queued','preparing','ready','uploading','uploaded','submitting','unknown','confirmed','failed')),
    paths_json    TEXT NOT NULL,
    video_json    TEXT,
    file_stamp    TEXT,
    cid           INTEGER,
    cleaned       INTEGER NOT NULL DEFAULT 0,
    handled       INTEGER NOT NULL DEFAULT 0,
    needs_mask    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (session_id, part_no),
    UNIQUE (segment_id)
);

-- Keep the queue consistent when deferred removal happens minutes or hours later.
CREATE TRIGGER segment_part_deleted AFTER UPDATE OF state ON segments
WHEN NEW.state='deleted'
BEGIN
    UPDATE segment_submission_parts SET cleaned=1
    WHERE segment_id=NEW.id AND state='confirmed';
END;
