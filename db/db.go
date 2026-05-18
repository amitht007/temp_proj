package db

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// InitDB initializes the database connection pool and pings the database.
func InitDB(ctx context.Context, dbURL string) (*pgxpool.Pool, error) {
	poolConfig, err := pgxpool.ParseConfig(dbURL)
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return nil, err
	}

	if err := pool.Ping(ctx); err != nil {
		return nil, err
	}

	return pool, nil
}

// GetMerchantWebhook retrieves the webhook URL and secret for a given merchant.
func GetMerchantWebhook(ctx context.Context, pool *pgxpool.Pool, merchantID string) (webhookURL string, webhookSecret string, err error) {
	query := `SELECT webhook_url, webhook_secret FROM merchants WHERE merchant_id = $1`

	var urlPtr, secretPtr *string
	err = pool.QueryRow(ctx, query, merchantID).Scan(&urlPtr, &secretPtr)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// No error, just return empty strings
			return "", "", nil
		}
		// Actual DB connection or query execution failure
		return "", "", err
	}

	if urlPtr == nil {
		// webhook_url is NULL
		return "", "", nil
	}
	webhookURL = *urlPtr

	if secretPtr != nil {
		webhookSecret = *secretPtr
	}

	return webhookURL, webhookSecret, nil
}
