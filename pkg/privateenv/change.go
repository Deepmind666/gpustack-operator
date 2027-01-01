package privateenv

import (
	"path"
	"slices"
	"strings"
	"unicode/utf8"

	"gpustack.ai/gpustack/pkg/utils/json"
)

// Change describes a regular file, directory, symbolic link or deletion.
// Mode holds Unix permission bits. Only regular files reference content.
type Change struct {
	Path   string `json:"path"`
	Kind   string `json:"kind"`
	Mode   uint32 `json:"mode"`
	UID    uint32 `json:"uid"`
	GID    uint32 `json:"gid"`
	Digest string `json:"digest,omitempty"`
	Target string `json:"target,omitempty"`
}

func (c Change) valid(s Scope) bool {
	if c.Mode > 0o7777 {
		return false
	}
	if c.Kind != "directory" {
		for _, root := range s.excluded {
			if contains(c.Path, root) {
				return false
			}
		}
	}
	switch c.Kind {
	case "file":
		return digestPattern.MatchString(c.Digest) && c.Target == ""
	case "directory":
		return c.Digest == "" && c.Target == ""
	case "delete":
		return c.Digest == "" && c.Target == "" && c.Mode == 0 && c.UID == 0 && c.GID == 0
	case "symlink":
		if c.Digest != "" || c.Target == "" || !utf8.ValidString(c.Target) || strings.ContainsRune(c.Target, 0) {
			return false
		}
		target := c.Target
		if !path.IsAbs(target) {
			target = path.Join(path.Dir(c.Path), target)
		}
		ok, err := s.Includes(path.Clean(target))
		return err == nil && ok
	default:
		return false
	}
}

// An explicit empty delta is valid. A missing inventory is not.
func inventory(scope Scope, input []Change) ([]Change, string, error) {
	if input == nil || len(scope.excluded) == 0 {
		return nil, "", ErrIntegrity
	}
	changes := make([]Change, 0, len(input))
	for _, c := range input {
		include, err := scope.Includes(c.Path)
		if err != nil {
			return nil, "", err
		}
		if !include {
			continue
		}
		if !c.valid(scope) {
			return nil, "", ErrIntegrity
		}
		changes = append(changes, c)
	}
	slices.SortFunc(changes, func(a, b Change) int { return strings.Compare(a.Path, b.Path) })
	seen := make(map[string]string, len(changes))
	for _, c := range changes {
		if _, exists := seen[c.Path]; exists {
			return nil, "", ErrIntegrity
		}
		for dir := path.Dir(c.Path); dir != "/"; dir = path.Dir(dir) {
			if kind, exists := seen[dir]; exists && kind != "directory" {
				return nil, "", ErrIntegrity
			}
		}
		seen[c.Path] = c.Kind
	}
	data, err := json.Marshal(changes)
	if err != nil {
		return nil, "", ErrIntegrity
	}
	return changes, checksum(data), nil
}
