package db

import (
	"context"
	"log/slog"

	"webhook-dispatcher/dispatcher"
)

// MerchantDetails represents the data fetched from the 'merchants' collection
type MerchantDetails struct {
	WalletID int
	UserID   string
}

// FetchMerchantDetails is a placeholder for hitting the MongoDB 'merchants' collection
func FetchMerchantDetails(ctx context.Context, merchantID string) (MerchantDetails, error) {
	slog.Info("DB [MOCK]: Fetching merchant details", "merchant_id", merchantID)
	// Placeholder values
	return MerchantDetails{
		WalletID: 500077,
		UserID:   "9999999925",
	}, nil
}

// SaveTransaction is a placeholder for saving the combined data into the 'transactions' collection
func SaveTransaction(ctx context.Context, event dispatcher.PaymentEvent, details MerchantDetails) error {
	slog.Info("DB [MOCK]: Saving transaction record", "txn_id", event.TxnID, "status", "processing")
	return nil
}

// UpdateTransactionStatus is a placeholder for updating the transaction status after webhook delivery
func UpdateTransactionStatus(ctx context.Context, txnID string, status string) error {
	slog.Info("DB [MOCK]: Updating transaction status", "txn_id", txnID, "new_status", status)
	return nil
}
