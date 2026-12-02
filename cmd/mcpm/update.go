package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

const githubRepo = "noir-chat-9661/mcpm"

func cmdUpdate(a cliArgs) error {
	targetTag := strings.TrimSpace(a.flags["version"])
	force := a.flags["force"] == "true"

	if targetTag == "" {
		fmt.Println("mcpm: 最新リリースを確認しています...")
		latest, err := fetchLatestTag()
		if err != nil {
			return err
		}
		targetTag = latest
	}
	if !strings.HasPrefix(targetTag, "v") {
		targetTag = "v" + targetTag
	}

	if !force && version != "dev" && version == targetTag {
		fmt.Printf("mcpm: すでに最新バージョン (%s) です\n", version)
		return nil
	}

	assetName, isZip, err := expectedAssetName(targetTag)
	if err != nil {
		return err
	}

	downloadURL := fmt.Sprintf("https://github.com/%s/releases/download/%s/%s", githubRepo, targetTag, assetName)
	fmt.Printf("mcpm: %s (%s) をダウンロードしています...\n", targetTag, assetName)

	data, err := downloadBytes(downloadURL)
	if err != nil {
		return fmt.Errorf("ダウンロード失敗: %w", err)
	}

	tmpDir, err := os.MkdirTemp("", "mcpm-update-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	mcpmName, mcpmdName := "mcpm", "mcpmd"
	if runtime.GOOS == "windows" {
		mcpmName, mcpmdName = "mcpm.exe", "mcpmd.exe"
	}

	extracted, err := extractBinaries(data, isZip, tmpDir, []string{mcpmName, mcpmdName})
	if err != nil {
		return fmt.Errorf("アーカイブ展開失敗: %w", err)
	}
	newMcpm, ok1 := extracted[mcpmName]
	newMcpmd, ok2 := extracted[mcpmdName]
	if !ok1 || !ok2 {
		return fmt.Errorf("アーカイブ内に %s または %s が見つかりませんでした", mcpmName, mcpmdName)
	}

	// Stop running mcpmd first so Windows file locks are released before replacing binaries.
	if isDaemonRunning() {
		fmt.Println("mcpm: 稼働中の mcpmd を停止しています...")
		var res struct{ OK bool }
		_ = call("POST", "/shutdown", nil, &res)
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) && isDaemonRunning() {
			time.Sleep(100 * time.Millisecond)
		}
	}

	exePath, err := os.Executable()
	if err != nil {
		return err
	}
	if resolved, rerr := filepath.EvalSymlinks(exePath); rerr == nil {
		exePath = resolved
	}
	binDir := filepath.Dir(exePath)

	if err := installBinary(newMcpm, exePath); err != nil {
		return fmt.Errorf("%s の更新に失敗しました: %w", mcpmName, err)
	}
	if err := installBinary(newMcpmd, filepath.Join(binDir, mcpmdName)); err != nil {
		return fmt.Errorf("%s の更新に失敗しました: %w", mcpmdName, err)
	}

	fmt.Printf("mcpm: %s -> %s に更新しました！\n", version, targetTag)
	return nil
}

func fetchLatestTag() (string, error) {
	url := fmt.Sprintf("https://api.github.com/repos/%s/releases/latest", githubRepo)
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "mcpm-updater")
	req.Header.Set("Accept", "application/vnd.github+json")

	client := &http.Client{Timeout: 15 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("GitHub API への接続に失敗しました: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("GitHub API エラー: HTTP %d", resp.StatusCode)
	}

	var payload struct {
		TagName string `json:"tag_name"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", err
	}
	if payload.TagName == "" {
		return "", errors.New("最新リリースのタグを取得できませんでした")
	}
	return payload.TagName, nil
}

func expectedAssetName(tag string) (string, bool, error) {
	goos := runtime.GOOS
	goarch := runtime.GOARCH
	if (goos != "darwin" && goos != "linux" && goos != "windows") || (goarch != "amd64" && goarch != "arm64") {
		return "", false, fmt.Errorf("未対応のプラットフォームです: %s/%s", goos, goarch)
	}
	if goos == "windows" {
		return fmt.Sprintf("mcpm_%s_windows_%s.zip", tag, goarch), true, nil
	}
	return fmt.Sprintf("mcpm_%s_%s_%s.tar.gz", tag, goos, goarch), false, nil
}

func downloadBytes(url string) ([]byte, error) {
	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "mcpm-updater")

	client := &http.Client{Timeout: 120 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d (%s)", resp.StatusCode, url)
	}
	return io.ReadAll(resp.Body)
}

func extractBinaries(archive []byte, isZip bool, dstDir string, wanted []string) (map[string]string, error) {
	wantSet := make(map[string]bool, len(wanted))
	for _, w := range wanted {
		wantSet[w] = true
	}
	out := make(map[string]string)

	if isZip {
		zr, err := zip.NewReader(bytes.NewReader(archive), int64(len(archive)))
		if err != nil {
			return nil, err
		}
		for _, f := range zr.File {
			if f.FileInfo().IsDir() {
				continue
			}
			base := filepath.Base(f.Name)
			if !wantSet[base] {
				continue
			}
			rc, err := f.Open()
			if err != nil {
				return nil, err
			}
			dst := filepath.Join(dstDir, base)
			err = writeStreamToFile(dst, rc)
			_ = rc.Close()
			if err != nil {
				return nil, err
			}
			out[base] = dst
		}
		return out, nil
	}

	gz, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		return nil, err
	}
	defer gz.Close()

	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		base := filepath.Base(hdr.Name)
		if !wantSet[base] {
			continue
		}
		dst := filepath.Join(dstDir, base)
		if err := writeStreamToFile(dst, tr); err != nil {
			return nil, err
		}
		out[base] = dst
	}
	return out, nil
}

func writeStreamToFile(dst string, r io.Reader) error {
	f, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	_, cErr := io.Copy(f, r)
	closeErr := f.Close()
	if cErr != nil {
		return cErr
	}
	return closeErr
}

func installBinary(srcPath, dstPath string) error {
	tmpPath := dstPath + ".tmp"
	src, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	err = writeStreamToFile(tmpPath, src)
	_ = src.Close()
	if err != nil {
		return err
	}

	if err := os.Rename(tmpPath, dstPath); err == nil {
		return nil
	}

	// On Windows a running executable cannot be overwritten directly, but can be renamed aside.
	oldPath := dstPath + ".old"
	_ = os.Remove(oldPath)
	if err := os.Rename(dstPath, oldPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Rename(oldPath, dstPath)
		_ = os.Remove(tmpPath)
		return err
	}
	_ = os.Remove(oldPath)
	return nil
}
