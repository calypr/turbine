package postgres

//go:generate go run -mod=mod entgo.io/ent/cmd/ent generate --feature sql/upsert --target ./internal/generated/ent ./schema
