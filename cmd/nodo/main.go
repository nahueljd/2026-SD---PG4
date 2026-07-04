package main

import (
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"strconv"
	"strings"
	"time"

	"sd-datastore/pkg/gossip"
	"sd-datastore/pkg/replicacion"
)

var (
	idNodo         string
	puertoHTTP     string
	puertoRPC      string
	pares          []string
	miDireccionRPC string
	gossipNodo     *gossip.NodoGossip
	servicioQ      *replicacion.ServicioQuorum
	configQ        replicacion.QuorumConfig
)

func main() {
	idNodo = os.Getenv("NODO_ID")
	if idNodo == "" {
		idNodo = "1"
	}
	puertoHTTP = os.Getenv("HTTP_PORT")
	if puertoHTTP == "" {
		puertoHTTP = "8080"
	}
	puertoRPC = os.Getenv("RPC_PORT")
	if puertoRPC == "" {
		puertoRPC = "5000"
	}

	pares = parsearPares(os.Getenv("PEERS"))

	// TODO 12: Parsear QUORUM_N, QUORUM_W, QUORUM_R de las variables de entorno.
	// Valores por defecto: N=3, W=2, R=2.
	configQ = replicacion.QuorumConfig{N: 3, W: 2, R: 2}
	if n, err := strconv.Atoi(os.Getenv("QUORUM_N")); err == nil {
		configQ.N = n
	}
	if w, err := strconv.Atoi(os.Getenv("QUORUM_W")); err == nil {
		configQ.W = w
	}
	if r, err := strconv.Atoi(os.Getenv("QUORUM_R")); err == nil {
		configQ.R = r
	}

	idNum, _ := strconv.Atoi(idNodo)
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "localhost"
	}
	miDireccionRPC = fmt.Sprintf("%s:%s", hostname, puertoRPC)

	// Inicializar gossip
	gossipNodo = gossip.NuevoNodo(idNum, miDireccionRPC)

	seed := os.Getenv("SEED")
	if seed != "" {
		gossipNodo.Unirse(seed)
	}

	// TODO 13: Inicializar Store, ServicioQuorum y QuorumConfig.
	storeLocal := replicacion.NuevoStore()
	servicioQ = &replicacion.ServicioQuorum{
		NodoID: idNodo,
		Store:  storeLocal,
		Pares:  pares,
		Config: configQ,
	}

	// Endpoints HTTP
	http.HandleFunc("/estado", manejadorEstado)
	http.HandleFunc("/datos/", manejadorDatos)

	// Servicio RPC
	go iniciarRPC()

	// Loop anti-entropia
	go bucleAntiEntropia()

	addr := ":" + puertoHTTP
	fmt.Printf("[NODO %s] Escuchando HTTP en %s, RPC en %s\n", idNodo, addr, puertoRPC)
	log.Fatal(http.ListenAndServe(addr, nil))
}

// TODO 12b: Implementar parsearPares (usen de PG3).
// Convierte "1=host:port,2=host:port,..." en []string con direcciones RPC.
func parsearPares(peersEnv string) []string {
	var result []string
	if peersEnv == "" {
		return result
	}
	elementos := strings.Split(peersEnv, ",")
	for _, e := range elementos {
		partes := strings.SplitN(e, "=", 2)
		if len(partes) == 2 {
			result = append(result, partes[1]) // guardamos solo el "host:port"
		}
	}
	return result
}

// TODO 14: Implementar iniciarRPC.
// Crear listener TCP, registrar ServicioGossip y ServicioQuorum, atender conexiones.
func iniciarRPC() {
	server := rpc.NewServer()
	
	// Registramos Quorum
	err := server.RegisterName("ServicioQuorum", servicioQ)
	if err != nil {
		log.Fatalf("Error registrando ServicioQuorum: %v", err)
	}

	// Registramos Gossip (A la espera de tu código exacto de la PG3)
	// err = server.RegisterName("ServicioGossip", gossipNodo)
	
	l, err := net.Listen("tcp", ":"+puertoRPC)
	if err != nil {
		log.Fatalf("Error al iniciar TCP en puerto %s: %v", puertoRPC, err)
	}

	for {
		conn, err := l.Accept()
		if err != nil {
			log.Printf("Error aceptando conexion RPC: %v", err)
			continue
		}
		go server.ServeConn(conn)
	}
}

// TODO 15: Implementar bucleAntiEntropia.
// Cada 5 segundos obtener un par con gossipNodo.AntiEntropia(),
// conectarse via RPC, intercambiar miembros y fusionar.
func bucleAntiEntropia() {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		// COMPLETAR con tu lógica exacta de la PG3 para hacer el match de miembros.
		// Generalmente acá hacés el pull de la lista de miembros del gossipNodo
		// y le pegás a un nodo aleatorio.
	}
}

// manejadorEstado responde GET /estado con informacion del nodo.
func manejadorEstado(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"node_id":  idNodo,
		"miembros": gossipNodo.ObtenerMiembros(),
		"quorum": map[string]int{
			"N": configQ.N,
			"W": configQ.W,
			"R": configQ.R,
		},
		"pares": pares,
	})
}

// manejadorDatos maneja PUT /datos/{clave} y GET /datos/{clave}.
func manejadorDatos(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	partes := strings.Split(strings.TrimPrefix(r.URL.Path, "/datos/"), "/")
	if len(partes) == 0 || partes[0] == "" {
		http.Error(w, `{"error":"falta clave"}`, http.StatusBadRequest)
		return
	}
	clave := partes[0]

	// El clúster completo sobre el cual aplicar el quórum incluye a los pares
	// configurados MÁS el nodo local actual.
	clusterTotal := append(pares, miDireccionRPC)

	switch r.Method {
	case http.MethodPut:
		var body struct {
			Valor string `json:"valor"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, `{"error":"`+err.Error()+`"}`, http.StatusBadRequest)
			return
		}

		timestamp := time.Now().UnixNano()
		exito := replicacion.CoordinarEscritura(clave, body.Valor, timestamp, clusterTotal, configQ.W)

		if !exito {
			http.Error(w, `{"error":"quorum de escritura no alcanzado"}`, http.StatusServiceUnavailable)
			return
		}
		
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})

	case http.MethodGet:
		valor, _, exito := replicacion.CoordinarLectura(clave, clusterTotal, configQ.R)

		if !exito {
			http.Error(w, `{"error":"quorum de lectura no alcanzado o clave no encontrada"}`, http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"valor": valor})

	default:
		http.Error(w, `{"error":"metodo no soportado"}`, http.StatusMethodNotAllowed)
	}
}