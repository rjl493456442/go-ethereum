// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

package main

import (
	"context"
	"errors"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"golang.org/x/net/proxy"
)

const (
	allProxyEnv      = "ALL_PROXY"
	allProxyEnvLower = "all_proxy"
	noProxyEnv       = "NO_PROXY"
	noProxyEnvLower  = "no_proxy"
)

func configureP2PProxy(cfg *p2p.Config) error {
	if cfg.Dialer != nil || cfg.NoDial || cfg.MaxPeers == 0 {
		return nil
	}
	env := os.Getenv(allProxyEnv)
	if env == "" {
		env = os.Getenv(allProxyEnvLower)
	}
	if env == "" {
		return nil
	}
	noProxy := os.Getenv(noProxyEnv)
	if noProxy == "" {
		noProxy = os.Getenv(noProxyEnvLower)
	}
	for entry := range strings.SplitSeq(noProxy, ",") {
		if strings.TrimSpace(entry) == "*" {
			return nil
		}
	}

	proxyURL, err := url.Parse(env)
	if err != nil {
		return err
	}
	if proxyURL.Hostname() == "" || (proxyURL.Scheme != "socks5" && proxyURL.Scheme != "socks5h") {
		return errors.New(allProxyEnv + " or " + allProxyEnvLower + " must be a socks5:// or socks5h:// URL with a host")
	}
	direct := new(net.Dialer)
	socks, err := proxy.FromURL(proxyURL, direct)
	if err != nil {
		return err
	}
	dialer := proxy.NewPerHost(socks, direct)
	dialer.AddFromString(noProxy)
	cfg.Dialer = p2pProxyDialer{dialer}
	log.Info("Configured SOCKS5 proxy for outbound P2P connections", "addr", proxyURL.Host)
	return nil
}

type p2pProxyDialer struct {
	dialer *proxy.PerHost
}

func (d p2pProxyDialer) Dial(ctx context.Context, dest *enode.Node) (net.Conn, error) {
	addr, ok := dest.TCPEndpoint()
	if !ok {
		return nil, errors.New("node does not provide TCP port")
	}
	// The timeout covers connecting to the proxy and the SOCKS handshake.
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	conn, err := d.dialer.DialContext(ctx, "tcp", addr.String())
	if err != nil {
		return nil, err
	}
	// Report the peer endpoint in logs and peer metadata.
	return &p2pProxyConn{Conn: conn, remoteAddr: net.TCPAddrFromAddrPort(addr)}, nil
}

type p2pProxyConn struct {
	net.Conn
	remoteAddr *net.TCPAddr
}

func (c *p2pProxyConn) RemoteAddr() net.Addr {
	return c.remoteAddr
}
