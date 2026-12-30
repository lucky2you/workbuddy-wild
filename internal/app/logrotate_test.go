package app

import (
	"log"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rockswang/workbuddy-wild/internal/config"
)

// TestLogRotateDoesNotDeadlock 验证：日志超限轮转时不得在 Write 内回调 log.Printf。
//
// 背景：2026-12-28 事故 —— logWriter.maybeRotate 在标准库 log 持锁的 Write 里调用
// log.Printf，Logger.mu 不可重入导致永久死锁；之后所有 log.Printf 卡住，请求随之无响应。
func TestLogRotateDoesNotDeadlock(t *testing.T) {
	dir := t.TempDir()
	fp := filepath.Join(dir, "app.log")
	f, err := os.OpenFile(fp, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(strings.Repeat("x", maxLogSize+1)); err != nil {
		t.Fatal(err)
	}
	a := &App{
		cfg:     &config.Config{StateFile: filepath.Join(dir, "state.json")},
		logFile: f,
	}
	old := log.Writer()
	log.SetOutput(&logWriter{app: a})
	defer func() {
		log.SetOutput(old)
		a.Close()
	}()

	done := make(chan struct{})
	go func() {
		log.Println("rotate test")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("日志轮转死锁：log.Println 在 2s 内未返回")
	}
	if _, err := os.Stat(fp + ".1"); err != nil {
		t.Fatalf("未生成轮转备份 app.log.1: %v", err)
	}
}
