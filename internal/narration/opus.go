package narration

import (
	"encoding/binary"
)

// OpusLimit は共有音声の検証と転送に使う上限バイト数。
const OpusLimit = 5_000_000

// OpusDuration は Spring の共有 Opus で必須の CRC、mono 20ms CBR と時刻を検証する。
func OpusDuration(data []byte) (float64, bool) {
	if len(data) > OpusLimit {
		return 0, false
	}
	order := binary.LittleEndian
	var offset, page int
	var serial uint32
	var before, packets int64
	var skip uint16
	ended := false

	// ページ境界、連番、CRC の順で確認する。範囲が確定するまでペイロードや次のページは読まない。
	for offset < len(data) && !ended {
		if len(data)-offset < 27 || string(data[offset:offset+4]) != "OggS" || data[offset+4] != 0 {
			return 0, false
		}
		flags, segments := data[offset+5], int(data[offset+26])
		body := offset + 27 + segments
		if segments == 0 || body > len(data) || order.Uint32(data[offset+18:offset+22]) != uint32(page) {
			return 0, false
		}
		end := body
		for _, value := range data[offset+27 : body] {
			end += int(value)
		}
		if end > len(data) || order.Uint32(data[offset+22:offset+26]) != oggCRC(data[offset:end]) {
			return 0, false
		}

		// ヘッダーから確定したシリアルと事前スキップを、タグと音声ページの検証に使う。
		samples := int64(order.Uint64(data[offset+6 : offset+14]))
		pageSerial := order.Uint32(data[offset+14 : offset+18])
		if page == 0 {
			if flags != 2 || samples != 0 || segments != 1 || end-body != 19 ||
				string(data[body:body+8]) != "OpusHead" ||
				data[body+8] != 1 || data[body+9] != 1 || data[body+18] != 0 {
				return 0, false
			}
			serial = pageSerial
			skip = order.Uint16(data[body+10 : body+12])
		} else if pageSerial != serial {
			return 0, false
		} else if page == 1 {
			if flags != 0 || samples != 0 || end-body < 16 || string(data[body:body+8]) != "OpusTags" || data[body-1] == 255 {
				return 0, false
			}
		} else {
			if flags != 0 && flags != 4 {
				return 0, false
			}
			for index, size := range data[offset+27 : body] {
				begin := body + 60*index
				if size != 60 || begin+60 > end || !mono20ms(data[begin:begin+60]) {
					return 0, false
				}
			}

			// 正しいパケットを数えた後、累積サンプル数と最後のページで許す端数を確認する。
			packets += int64(segments)
			expected := packets * 960
			ended = flags == 4
			if samples <= before || samples > expected ||
				ended && samples <= expected-960 ||
				!ended && samples != expected {
				return 0, false
			}
			before = samples
		}
		offset = end
		page++
	}

	// 終端と全バイトの消費を確認してから、事前スキップ分を引いた再生秒数を返す。
	if !ended || offset != len(data) || before <= int64(skip) {
		return 0, false
	}
	return float64(before-int64(skip)) / 48000, true
}

// mono20ms は長さが検証済みの 60 バイトの Opus パケットを受け、モノラル 20ms を満たすか判定する。
// 呼び出し元がパケットの切り出しと長さを確認する。この関数は不足したバイトを補わない。
func mono20ms(packet []byte) bool {
	toc := packet[0]
	if toc&4 != 0 {
		return false
	}

	// チャンネルを確認した後、構成値の範囲ごとに 48kHz 換算のフレームサンプル数を求める。
	cfg := toc >> 3
	var samples int
	switch {
	case cfg < 12:
		samples = []int{480, 960, 1920, 2880}[cfg&3]
	case cfg < 16:
		samples = 480 * (1 + int(cfg&1))
	default:
		samples = 120 << uint(cfg&3)
	}

	// サンプル数に加えてパケットのフレーミングを確認し、複数フレームを 20ms と数えない。
	framing := toc & 3
	return samples == 960 &&
		(framing == 0 ||
			framing == 3 && packet[1]&63 == 1 && (packet[1]&64 == 0 || packet[2] <= 57))
}

// oggCRC は呼び出し元が区切った Ogg ページの検証用 CRC を返す。
// 入力を変更せず、ページ内の既存チェックサム欄を 0 とみなして計算する。
func oggCRC(page []byte) uint32 {
	var crc uint32
	for index, value := range page {
		// 保存済みのチェックサムに依存せず、計算欄を空にしたときの CRC を再現する。
		if index >= 22 && index < 26 {
			value = 0
		}
		crc ^= uint32(value) << 24
		for i := 0; i < 8; i++ {
			if crc&0x80000000 != 0 {
				crc = (crc << 1) ^ 0x04c11db7
			} else {
				crc <<= 1
			}
		}
	}
	return crc
}
