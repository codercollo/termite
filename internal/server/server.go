package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/codercollo/termite/internal/config"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type Server struct {
	cfg        config.Config
	logger     zerolog.Logger
	backend    KVBackend
	internal   ClusterInternalBackend
	auth       *Authenticator
	grpcServer *grpc.Server
	httpServer *http.Server
	grpcLn     net.Listener
	httpLn     net.Listener
}

func New(cfg config.Config, backend KVBackend, logger zerolog.Logger) (*Server, error) {
	auth := NewAuthenticator(cfg.APIKey)

	grpcOpts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxEntryBytes * 2),
		grpc.UnaryInterceptor(auth.UnaryInterceptor()),
	}
	creds, tlsCfg, err := LoadMutualTLS(cfg.TLSCACert, cfg.TLSServerCert, cfg.TLSServerKey)
	if err != nil {
		return nil, err
	}
	if creds != nil {
		grpcOpts = append(grpcOpts, grpc.Creds(creds))
	}

	gs := grpc.NewServer(grpcOpts...)
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(gs, hs)

	s := &Server{
		cfg:        cfg,
		logger:     logger,
		backend:    backend,
		auth:       auth,
		grpcServer: gs,
	}

	mux := http.NewServeMux()
	s.registerRESTRoutes(mux)
	s.registerInternalRoutes(mux)

	s.httpServer = &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           auth.HTTPMiddleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		TLSConfig:         tlsCfg,
	}

	return s, nil
}

func (s *Server) GRPCServer() *grpc.Server {
	return s.grpcServer
}

func (s *Server) Start(ctx context.Context) error {
	var err error
	s.grpcLn, err = net.Listen("tcp", s.cfg.GRPCAddr)
	if err != nil {
		return fmt.Errorf("listen grpc: %w", err)
	}
	s.httpLn, err = net.Listen("tcp", s.cfg.HTTPAddr)
	if err != nil {
		_ = s.grpcLn.Close()
		return fmt.Errorf("listen http: %w", err)
	}

	s.logger.Info().
		Str("node_id", s.cfg.NodeID).
		Str("grpc_addr", s.grpcLn.Addr().String()).
		Str("http_addr", s.httpLn.Addr().String()).
		Msg("termite server listening")

	g, gCtx := errgroup.WithContext(ctx)

	g.Go(func() error {
		if err := s.grpcServer.Serve(s.grpcLn); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("grpc serve: %w", err)
		}
		return nil
	})

	g.Go(func() error {
		err := s.httpServer.Serve(s.httpLn)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("http serve: %w", err)
		}
		return nil
	})

	g.Go(func() error {
		<-gCtx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
		defer cancel()

		s.logger.Info().Msg("shutting down termite server")
		_ = s.httpServer.Shutdown(shutdownCtx)
		stopped := make(chan struct{})
		go func() {
			s.grpcServer.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-shutdownCtx.Done():
			s.grpcServer.Stop()
		}
		return nil
	})

	return g.Wait()
}
