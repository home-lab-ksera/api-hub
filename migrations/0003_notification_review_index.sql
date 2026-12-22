CREATE INDEX notifications_review ON notifications (id DESC)
    WHERE state IN ('failed', 'uncertain');
