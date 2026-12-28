package systemdisk

import (
	"os"
	"path/filepath"
	"testing"
)

func launchFixture() Launch {
	const first = "bbbbbbbbbbbb4bbb8bbbbbbbbbbbbbbb"
	return Launch{Disk: Disk{
		Owner: "gpustack-user-12", Environment: "aaaaaaaaaaaa4aaabaaaaaaaaaaaaaaa", Origin: first,
		Base: sum([]byte("base")), ClaimUID: "private-1",
	}, Run: first}
}

func TestMissingOrDirtyDisk(t *testing.T) {
	launch := launchFixture()
	dir := t.TempDir()
	if err := CheckFilesystem(dir, true); err == nil {
		t.Fatal("accepted directory within host filesystem")
	}
	launch.Run = "cccccccccccc4ccc8ccccccccccccccc"
	if _, err := Prepare(dir, launch); err == nil {
		t.Fatal("initialized replacement on restart")
	}
	launch.Run = launch.Origin
	if err := os.WriteFile(filepath.Join(dir, "unrelated"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Prepare(dir, launch); err == nil {
		t.Fatal("accepted nonempty disk")
	}
}

func TestPrivateWritableLayer(t *testing.T) {
	if os.Geteuid() != 0 {
		t.Skip("run in the isolated Go builder with root-owned fixture files")
	}
	launch := launchFixture()
	dir := t.TempDir()
	upper, err := Prepare(dir, launch)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(upper, "only-change"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	launch.Run = "cccccccccccc4ccc8ccccccccccccccc"
	again, err := Prepare(dir, launch)
	if err != nil || again != upper {
		t.Fatalf("restart %s: %v", again, err)
	}
	for _, modify := range []func(*Launch){
		func(l *Launch) { l.Owner = "gpustack-user-13" },
		func(l *Launch) { l.Base = sum([]byte("updated")) },
		func(l *Launch) { l.ClaimUID = "replacement" },
		func(l *Launch) { l.Environment = l.Run },
		func(l *Launch) { l.Origin = l.Run },
	} {
		changed := launch
		modify(&changed)
		if _, err = Prepare(dir, changed); err == nil {
			t.Fatal("crossed a disk identity boundary")
		}
	}
	if err = os.Remove(filepath.Join(upper, "only-change")); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(upper); err != nil {
		t.Fatal(err)
	}
	if err = os.Symlink(dir, upper); err != nil {
		t.Fatal(err)
	}
	if _, err = Prepare(dir, launch); err == nil {
		t.Fatal("followed a symlink in trusted layout")
	}
}

func TestSystemDiskFlushDoesNotInitialize(t *testing.T) {
	l := launchFixture()
	l.Run, l.Unused = "cccccccccccc4ccc8ccccccccccccccc", true
	dir := t.TempDir()
	if Flush(dir, l) == nil {
		t.Fatal("accepted uninitialized disk")
	}
	if _, err := os.Lstat(filepath.Join(dir, "system-v1")); !os.IsNotExist(err) {
		t.Fatal("flush created the missing disk")
	}
	if _, err := Prepare(dir, l); err != nil {
		t.Fatal(err)
	}
	l.Unused = false
	if _, err := Prepare(t.TempDir(), l); err == nil {
		t.Fatal("unused grant survived a new launch")
	}
	if os.Geteuid() == 0 {
		if err := Flush(dir, l); err != nil {
			t.Fatal(err)
		}
		l.ClaimUID = "new"
		if Flush(dir, l) == nil {
			t.Fatal("accepted a replacement")
		}
	}
}
