package types

// Request bodies. []byte fields are base64 on the wire. A nil slice means the field
// was absent or null, which the handlers reject where a value is required.

type AddKeyRequest struct {
	Key      string `json:"key"`
	IsMaster bool   `json:"isMaster"`
}

type KeySetMasterRequest struct {
	MasterStatus *bool `json:"masterStatus"`
}

type KeyPushRequest struct {
	Value []byte `json:"value"`
}

type KeyPushBatchRequest struct {
	Values [][]byte `json:"values"`
}

type KeyAckRequest struct {
	Value []byte `json:"value"`
}

type ImportRequest struct {
	Key      string   `json:"key"`
	IsMaster bool     `json:"isMaster"`
	Values   [][]byte `json:"values"`
}
