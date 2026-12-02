package delivery

import (
	configplatformv1 "github.com/gbbelskij/diplom/api/gen/go/configplatform/v1"
)

type Server struct {
	configplatformv1.UnimplementedWatchServiceServer
}

func NewServer() *Server {
	return &Server{}
}
