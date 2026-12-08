package core

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
)

// PublicationCapabilities describes complete file publication by one bound
// driver. Direct creation and other mutations have separate contracts.
// Create supports IfAbsent; Replace supports an unconditional publication.
// ObserveTarget promises a presence observation for the declared policies.
type PublicationCapabilities struct {
	Known          bool
	Create         bool
	Replace        bool
	RequiresLength bool
	ObserveTarget  bool
	// KeyConstraint supports atomic file/collection constraints on publication and removal.
	KeyConstraint bool
}

// PublicationCapabilityProvider optionally describes the prepared driver in
// a namespace it serves. The declaration is stable until retirement and is
// independent of caller permissions, file conflicts, and target conditions.
type PublicationCapabilityProvider interface {
	PublicationCapabilities(Namespace) PublicationCapabilities
}

// PublicationCapabilities reports the installed generation for a stat-admitted
// address without reading the target or granting permission to write it.
func (c *Core) PublicationCapabilities(ctx context.Context, p Principal, target Address) (PublicationCapabilities, error) {
	if c == nil {
		return PublicationCapabilities{}, Fail(InvalidRequest, nil)
	}
	if err := c.validateInput(ctx, target); err != nil {
		return PublicationCapabilities{}, err
	}
	u, _, err := c.admitAddress(ctx, p, StatAction, target, true)
	if err != nil {
		return PublicationCapabilities{}, err
	}
	if u == nil {
		return PublicationCapabilities{Known: true}, nil
	}
	defer u.release()
	d := u.mount.driver
	if _, ok := d.(FilePublisher); !ok {
		return PublicationCapabilities{Known: true}, nil
	}
	if provider, ok := d.(PublicationCapabilityProvider); ok {
		return provider.PublicationCapabilities(u.namespace), u.ctx.Err()
	}
	return PublicationCapabilities{}, nil
}

// WritePolicy distinguishes direct exclusive creation from complete publication.
// The zero value retains streaming creation, which may leave partial new content.
type WritePolicy struct {
	mode uint8
	when Condition
}

// Publish selects complete publication, creating or replacing a file by default.
// At most one predicate is accepted. Invalid policies fail before input is read.
func Publish(when ...Condition) WritePolicy {
	p := WritePolicy{mode: 1}
	if len(when) > 1 {
		p.mode = 255
	} else if len(when) == 1 {
		p.when = when[0]
	}
	return p
}

func (p WritePolicy) Complete() bool { return p.mode == 1 }

func (p WritePolicy) When() Condition { return p.when }

func (p WritePolicy) Validate() error {
	if p.mode > 1 || p.mode == 0 && !p.when.Empty() {
		return Fail(InvalidRequest, nil)
	}
	return p.when.Validate()
}

func (p WritePolicy) MarshalJSON() ([]byte, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	mode := "create_new"
	if p.Complete() {
		mode = "publish"
	}
	return json.Marshal(struct {
		Mode string    `json:"mode"`
		When Condition `json:"when"`
	}{mode, p.when})
}

func (p *WritePolicy) UnmarshalJSON(data []byte) error {
	var wire struct {
		Mode string    `json:"mode"`
		When Condition `json:"when"`
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(&wire); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return Fail(InvalidRequest, nil)
	}
	switch wire.Mode {
	case "create_new":
		*p = WritePolicy{when: wire.When}
	case "publish":
		*p = Publish(wire.When)
	default:
		return Fail(InvalidRequest, nil)
	}
	return p.Validate()
}

// TargetPresence is a native observation made while preparing or committing a
// mutation. It is not a version guard or a promise about concurrent writers.
type TargetPresence uint8

const (
	TargetUnknown TargetPresence = iota
	TargetMissing
	TargetPresent
)

// PublicationOptions constrains native complete publication.
// ObserveTarget requests a presence observation for response classification.
// It does not strengthen When; ordinary publication need not perform that I/O.
type PublicationOptions struct {
	When          Condition
	ObserveTarget bool
	KeyConstraint *KeyConstraint
}

// KeyConstraint preserves a slash-delimited view during a key mutation. Root
// is empty or slash-terminated, relative to the selected key binding (native
// in driver options). A file needs an explicit parent marker below Root and
// cannot share its name with a collection. A zero-byte slash-terminated write
// creates a collection only when the entire name is free. The driver enforces
// these conditions at commit.
type KeyConstraint struct {
	Root string
}

func (u *use) nativeKeyConstraint(guard *KeyConstraint) (*KeyConstraint, error) {
	if guard == nil {
		return nil, nil
	}
	addr := u.address()
	root := guard.Root
	if addr.Namespace() != KeyNamespace || (root != "" && !strings.HasSuffix(root, "/")) ||
		!strings.HasPrefix(addr.Value(), root) || addr.Value() == root {
		return nil, Fail(InvalidRequest, nil)
	}
	if provider, ok := u.mount.driver.(PublicationCapabilityProvider); !ok ||
		!provider.PublicationCapabilities(KeyNamespace).KeyConstraint {
		return nil, Fail(UnsupportedOperation, nil)
	}
	return &KeyConstraint{Root: u.keyBase() + root}, nil
}
