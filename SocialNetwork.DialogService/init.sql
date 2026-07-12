CREATE TABLE IF NOT EXISTS messages (
                                        id BIGINT PRIMARY KEY,
                                        dialog_id UUID NOT NULL,
                                        sender_id UUID NOT NULL,
                                        receiver_id UUID NOT NULL,
                                        text TEXT NOT NULL,
                                        created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
    );

CREATE INDEX IF NOT EXISTS idx_messages_dialog_time ON messages (dialog_id, id DESC);
