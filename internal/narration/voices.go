package narration

import "slices"

// voiceOption は保存済みの識別子と、再生できる言語を同じ方針から公開する。
type voiceOption struct {
	ID        string   `json:"id"`
	Languages []string `json:"languages"`
	family    string
}

// DefaultVoice は音声指定のない既存リーダーに適用する。
const DefaultVoice = "marin"

var novelVoices = []voiceOption{
	{DefaultVoice, []string{"ja", "ko", "en"}, "openai"},
	{"cedar", []string{"ja", "ko", "en"}, "openai"},
	{"fish-audio-01", []string{"ja"}, "fish"},
	{"fish-audio-02", []string{"ja"}, "fish"},
	{"qwen-prepared-01", []string{"ja"}, "qwen"},
	{"qwen-prepared-02", []string{"ja"}, "qwen"},
}

// VoiceOptions は設定復元用の別名だけを返す。直接指定した Fish の合成・キャッシュキーは変更しない。
func VoiceOptions() map[string]any {
	return map[string]any{
		"defaultVoice": DefaultVoice,
		"voices":       novelVoices,
		"aliases":      map[string]string{"fish-audio-01": "qwen-prepared-01", "fish-audio-02": "qwen-prepared-02"},
	}
}

// VoiceFamily は未知の識別子と利用できない言語を区別し、依存先への要求前に拒否する。
func VoiceFamily(voice, language string) (string, string) {
	for _, option := range novelVoices {
		if option.ID == voice {
			if !slices.Contains(option.Languages, language) {
				return "", "NOVEL_AUDIO_VOICE_LANGUAGE_INVALID"
			}
			return option.family, ""
		}
	}
	return "", "NOVEL_AUDIO_VOICE_INVALID"
}
