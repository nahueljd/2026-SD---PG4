package gossip

import (
	"math/rand"
	"sync"
)

type NodoGossip struct {
	ID        int
	Direccion string
	Miembros  map[string]bool
	mu        sync.RWMutex
}

// TODO 2: Implementar NuevoNodo.
func NuevoNodo(id int, direccion string) *NodoGossip {
	return &NodoGossip{
		ID:        id,
		Direccion: direccion,
		Miembros:  map[string]bool{direccion: true}, // Se conoce a sí mismo
	}
}

// TODO 3: Implementar Unirse.
func (n *NodoGossip) Unirse(direccion string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.Miembros[direccion] = true
}

// TODO 4: Implementar AntiEntropia.
func (n *NodoGossip) AntiEntropia() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	
	var opciones []string
	for m := range n.Miembros {
		if m != n.Direccion {
			opciones = append(opciones, m)
		}
	}
	
	if len(opciones) == 0 {
		return ""
	}
	return opciones[rand.Intn(len(opciones))]
}

// TODO 5: Implementar ObtenerMiembros.
func (n *NodoGossip) ObtenerMiembros() []string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	
	var lista []string
	for m := range n.Miembros {
		lista = append(lista, m)
	}
	return lista
}

// TODO 6: Implementar FusionarMiembros.
func (n *NodoGossip) FusionarMiembros(nuevos []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, m := range nuevos {
		n.Miembros[m] = true
	}
}

// Estructuras RPC
type Intercambio struct {
	Remitente string
	Miembros  []string
}

type ArgsVacio struct{}

type RespIdentificacion struct {
	Direccion string
	ID        int
}

type ServicioGossip struct {
	Nodo *NodoGossip
}

func (s *ServicioGossip) Identificarse(_ ArgsVacio, resp *RespIdentificacion) error {
	resp.Direccion = s.Nodo.Direccion
	resp.ID = s.Nodo.ID
	return nil
}

// TODO 7: implementar anti-entropía (push-pull).
func (s *ServicioGossip) Intercambiar(req Intercambio, resp *Intercambio) error {
	// 1. Preparamos nuestra respuesta con lo que sabemos
	resp.Remitente = s.Nodo.Direccion
	resp.Miembros = s.Nodo.ObtenerMiembros()
	
	// 2. Agregamos lo que el remitente nos trajo
	s.Nodo.FusionarMiembros(req.Miembros)
	
	return nil
}