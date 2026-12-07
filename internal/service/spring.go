package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

const springResponseLimit = 32 << 20

type springAudio struct {
	origin *url.URL
	client *http.Client
}

// plan は既存 Spring の管理者経路へ回・音声と要求の認証情報を送り、共有音声の準備計画を取得する。
// 応答の原文改訂や断片リストが欠ける場合は、合成せずに上流応答エラーを返す。
func (s *springAudio) plan(ctx context.Context, auth http.Header, ep episode, voice string) (plan, error) {
	query := url.Values{"voice": {voice}, "contentType": {preparedFormat}}
	var response struct {
		Body *plan `json:"body"`
	}
	err := s.request(ctx, auth, http.MethodGet, ep, query, nil, &response)
	if err != nil {
		return plan{}, err
	}

	// 認証と通信が成功しても、原文改訂と有効な断片リストがそろうまで合成は始められない。
	if response.Body == nil || response.Body.Revision == "" || response.Body.Parts == nil {
		return plan{}, &failure{502, "NOVEL_AUDIO_PLAN_INVALID", false}
	}
	return *response.Body, nil
}

// upload は断片の識別材料と音声を管理者経路へ送って保存を依頼する。
// 応答の断片 ID が要求と異なれば、成功応答でも利用できない結果としてエラーを返す。
func (s *springAudio) upload(ctx context.Context, auth http.Header, ep episode, revision, voice string, item part, audio []byte) error {
	payload := struct {
		Revision string `json:"revision"`
		Segment  string `json:"segmentId"`
		Index    int    `json:"partIndex"`
		Voice    string `json:"voice"`
		TextHash string `json:"textSha256"`
		Audio    []byte `json:"audioBase64"`
		Type     string `json:"contentType"`
	}{revision, item.Segment, item.Index, voice, item.TextHash, audio, preparedFormat}
	var response struct {
		Body struct {
			Identity string `json:"identity"`
		} `json:"body"`
	}
	err := s.request(ctx, auth, http.MethodPut, ep, nil, payload, &response)
	if err != nil {
		return err
	}

	// 返却された識別子の一致を確認してから、要求した断片が保存されたものとして扱う。
	if response.Body.Identity != item.Identity {
		return &failure{502, "NOVEL_AUDIO_UPLOAD_RESULT_INVALID", false}
	}
	return nil
}

// request はセッションを固定 BE にだけ送信し、上流へのリダイレクトを許さない。
func (s *springAudio) request(ctx context.Context, auth http.Header, method string, ep episode, query url.Values, body, response any) error {
	u := *s.origin
	u.Path = fmt.Sprintf("/api/v1/admin/novel/audio-preparation/%s/%s/%s", ep.platform, ep.novel, ep.id)
	u.RawQuery = query.Encode()
	var reader io.Reader
	if body != nil {
		payload, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(payload)
	}
	r, err := http.NewRequestWithContext(ctx, method, u.String(), reader)
	if err != nil {
		return err
	}
	for _, name := range []string{"Authorization", "Cookie", "X-CSRF-Token", "X-XSRF-Token", "Origin"} {
		for _, value := range auth.Values(name) {
			r.Header.Add(name, value)
		}
	}
	r.Header.Set("Accept", "application/json")
	if body != nil {
		r.Header.Set("Content-Type", "application/json")
	}

	res, err := s.client.Do(r)
	if err != nil {
		return &failure{503, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		if res.StatusCode >= 400 && res.StatusCode < 500 {
			return &failure{res.StatusCode, "NOVEL_AUDIO_STORE_REJECTED", res.StatusCode == 429}
		}
		return &failure{502, "NOVEL_AUDIO_STORE_UNAVAILABLE", true}
	}

	// 応答サイズを制限し、破損・途中切断の応答を正常完了として扱わない。
	data, err := readBounded(res.Body, springResponseLimit)
	if err != nil || json.Unmarshal(data, response) != nil {
		return &failure{502, "NOVEL_AUDIO_STORE_RESPONSE_INVALID", false}
	}
	return nil
}

// readBounded は指定バイト数までの応答をまとめて返す。入出力エラーまたは指定上限を超えた本文はエラー。
// 上限と同じ長さの正しい応答を切り捨てないために、判定用の 1 バイト分だけ余分に読み取る。
func readBounded(reader io.Reader, bound int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(reader, bound+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > bound {
		return nil, fmt.Errorf("upstream response exceeds %d bytes", bound)
	}
	return data, nil
}
