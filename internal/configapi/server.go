package configapi

import (
	configplatformv1 "github.com/gbbelskij/diplom/api/gen/go/configplatform/v1"
)

type Server struct {
	configplatformv1.UnimplementedConfigServiceServer
}

func NewServer() *Server {
	return &Server{}
}
