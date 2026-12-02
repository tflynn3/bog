//go:build !linux || (!amd64 && !arm64)

package history

func (p *projectedIndex) checkCachedIdentity() error {
	f, err := p.openCaptured()
	if err != nil {
		return err
	}
	return f.Close()
}
