-- +goose Up
ALTER TABLE workers ADD COLUMN protocol_version text NOT NULL DEFAULT '1.0'; -- worker protocol version negotiated at registration

-- +goose Down
ALTER TABLE workers DROP COLUMN protocol_version;
