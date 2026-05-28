package controllers

type PushMessage struct {
	Data      string `json:"data"`
	MessageID string `json:"messageId"`
}

type PushPayload struct {
	Message      PushMessage `json:"message"`
	Subscription string      `json:"subscription"`
}
