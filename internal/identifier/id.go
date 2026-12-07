package identifier

import (
	"crypto/rand"
	"encoding/hex"
)

// NewID は公開 API が受け付ける UUID 形式の不透明な仕事 ID を生成する。
func NewID() string {
	var raw [16]byte
	_, _ = rand.Read(raw[:])

	// 乱数部分のうち形式に必要なバージョンとバリアントだけを揃える。
	raw[6] = (raw[6] & 15) | 64
	raw[8] = (raw[8] & 63) | 128
	value := hex.EncodeToString(raw[:])
	return value[:8] + "-" + value[8:12] + "-" + value[12:16] + "-" + value[16:20] + "-" + value[20:]
}
