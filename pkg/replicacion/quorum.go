package replicacion

import (
	"log"
	"net/rpc"
	"sync"
)

// Estructuras de mensajes RPC.
type ArgsEscritura struct {
	Clave     string
	Valor     string
	Timestamp int64
}
type RespEscritura struct {
	Exito  bool
	NodoID string
}
type ArgsLectura struct {
	Clave string
}
type RespLectura struct {
	Valor      string
	Timestamp  int64
	NodoID     string
	Encontrado bool
}

// TODO 1: Definir QuorumConfig con N, W, R.
// Agregar metodo Validar() bool que retorne W+R > N.
type QuorumConfig struct {
	N int
	W int
	R int
}

func (q QuorumConfig) Validar() bool {
	return q.W+q.R > q.N
}

// Registro guarda el valor y su marca de tiempo
type Registro struct {
	Valor     string
	Timestamp int64
}

// TODO 2: Store es el almacenamiento local con timestamps.
type Store struct {
	mu    sync.RWMutex
	datos map[string]Registro
}

// TODO 3: Implementar NuevoStore.
func NuevoStore() *Store {
	return &Store{
		datos: make(map[string]Registro),
	}
}

// TODO 4: Implementar Escribir.
// Si el timestamp recibido es mayor o igual al almacenado, actualizar.
// Retornar true si se actualizo, false si se ignoro.
func (s *Store) Escribir(clave, valor string, timestamp int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	reg, existe := s.datos[clave]
	if !existe || timestamp >= reg.Timestamp {
		s.datos[clave] = Registro{Valor: valor, Timestamp: timestamp}
		return true
	}
	return false
}

// TODO 5: Implementar Leer.
// Retornar valor, timestamp y un bool indicando si la clave existe.
func (s *Store) Leer(clave string) (string, int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	reg, existe := s.datos[clave]
	if existe {
		return reg.Valor, reg.Timestamp, true
	}
	return "", 0, false
}

// TODO 6: Implementar Sincronizar.
// Misma lógica que Escribir (es idempotente).
// Se usa para read-repair.
func (s *Store) Sincronizar(clave, valor string, timestamp int64) bool {
	return s.Escribir(clave, valor, timestamp)
}

// ServicioQuorum expone métodos RPC para lecturas y escrituras con quorum.
type ServicioQuorum struct {
	NodoID string
	Store  *Store
	Pares  []string
	Config QuorumConfig
}

// TODO 7: Implementar Escribir (RPC).
// Recibe ArgsEscritura, delega en Store.Escribir, responde con Exito=true y NodoID.
func (s *ServicioQuorum) Escribir(args ArgsEscritura, resp *RespEscritura) error {
	exito := s.Store.Escribir(args.Clave, args.Valor, args.Timestamp)
	resp.Exito = exito
	resp.NodoID = s.NodoID
	return nil
}

// TODO 8: Implementar Leer (RPC).
// Recibe ArgsLectura, delega en Store.Leer, responde con valor, timestamp y NodoID.
func (s *ServicioQuorum) Leer(args ArgsLectura, resp *RespLectura) error {
	valor, ts, existe := s.Store.Leer(args.Clave)
	resp.Valor = valor
	resp.Timestamp = ts
	resp.Encontrado = existe
	resp.NodoID = s.NodoID
	return nil
}

// TODO 9: Implementar Sincronizar (RPC).
// Recibe ArgsEscritura, delega en Store.Sincronizar para read-repair.
func (s *ServicioQuorum) Sincronizar(args ArgsEscritura, resp *RespEscritura) error {
	exito := s.Store.Sincronizar(args.Clave, args.Valor, args.Timestamp)
	resp.Exito = exito
	resp.NodoID = s.NodoID
	return nil
}

// CoordinarEscritura es la funcion cliente que coordina el quorum de escritura.
// Conecta RPC a cada par, invoca Escribir, y retorna true si W o mas confirmaron.
// TODO 10: Implementar CoordinarEscritura.
func CoordinarEscritura(clave, valor string, timestamp int64, nodos []string, w int) bool {
	var wg sync.WaitGroup
	var mu sync.Mutex
	exitos := 0

	args := ArgsEscritura{Clave: clave, Valor: valor, Timestamp: timestamp}

	for _, addr := range nodos {
		wg.Add(1)
		go func(direccion string) {
			defer wg.Done()
			cliente, err := rpc.Dial("tcp", direccion)
			if err != nil {
				return
			}
			defer cliente.Close()

			var resp RespEscritura
			err = cliente.Call("ServicioQuorum.Escribir", args, &resp)
			if err == nil && resp.Exito {
				mu.Lock()
				exitos++
				mu.Unlock()
			}
		}(addr)
	}
	wg.Wait()

	return exitos >= w
}

// CoordinarLectura es la funcion cliente que coordina el quorum de lectura.
// Conecta RPC a cada par, invoca Leer, y retorna el valor con el timestamp mas grande.
// Retorna true si obtuvo al menos R respuestas.
// TODO 11: Implementar CoordinarLectura.
func CoordinarLectura(clave string, nodos []string, r int) (string, int64, bool) {
	var wg sync.WaitGroup
	var mu sync.Mutex

	exitos := 0
	maxTs := int64(-1)
	mejorValor := ""
	encontrado := false

	args := ArgsLectura{Clave: clave}

	type NodoInfo struct {
		Addr  string
		Ts    int64
		Valor string
		Found bool
	}
	respuestas := make([]NodoInfo, 0, len(nodos))

	for _, addr := range nodos {
		wg.Add(1)
		go func(direccion string) {
			defer wg.Done()
			cliente, err := rpc.Dial("tcp", direccion)
			if err != nil {
				return
			}
			defer cliente.Close()

			var resp RespLectura
			err = cliente.Call("ServicioQuorum.Leer", args, &resp)
			if err == nil {
				mu.Lock()
				exitos++
				respuestas = append(respuestas, NodoInfo{
					Addr:  direccion,
					Ts:    resp.Timestamp,
					Valor: resp.Valor,
					Found: resp.Encontrado,
				})
				// Buscamos el dato más reciente
				if resp.Encontrado && resp.Timestamp > maxTs {
					maxTs = resp.Timestamp
					mejorValor = resp.Valor
					encontrado = true
				}
				mu.Unlock()
			}
		}(addr)
	}
	wg.Wait()

	// Si alcanzamos el quorum R
	if exitos >= r {
		// Lanzamos Read-Repair asíncrono para los nodos desactualizados
		if encontrado {
			for _, res := range respuestas {
				if !res.Found || res.Ts < maxTs {
					go func(direccion string, v string, ts int64) {
						c, err := rpc.Dial("tcp", direccion)
						if err == nil {
							var re RespEscritura
							log.Printf("[STORE] Read-repair %s=%s (ts=%d) en %s", clave, v, ts, direccion)
							_ = c.Call("ServicioQuorum.Sincronizar", ArgsEscritura{Clave: clave, Valor: v, Timestamp: ts}, &re)
							c.Close()
						}
					}(res.Addr, mejorValor, maxTs)
				}
			}
		}
		return mejorValor, maxTs, exitos >= r && encontrado
	}

	return "", 0, false
}