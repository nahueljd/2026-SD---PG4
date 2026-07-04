# sd-datastore

Proyecto base para la Practica Guiada 4: Replicacion con quórums + Gossip.

## Objetivo

Nodo que combina Gossip (membresía) + KV store replicado con quórums (N/W/R).

## Nota sobre la biblioteca Gossip

PG4 reutiliza `pkg/gossip` del PG3. El método `Identificarse` y los tipos `ArgsVacio`/`RespIdentificacion` son específicos de la estabilización del anillo Chord del PG3 y **no se usan en PG4**.

## Integrantes

- Diaz Jose Nahuel

## Ejecucion

### Local (3 nodos)

```bash
# Nodo 1 (seed)
NODO_ID=1 HTTP_PORT=8080 RPC_PORT=5000 \
  PEERS=2=localhost:5001,3=localhost:5002 \
  QUORUM_N=3 QUORUM_W=2 QUORUM_R=2 \
  go run ./cmd/nodo

# Nodo 2
NODO_ID=2 HTTP_PORT=8081 RPC_PORT=5001 \
  PEERS=1=localhost:5000,3=localhost:5002 \
  SEED=localhost:5000 \
  QUORUM_N=3 QUORUM_W=2 QUORUM_R=2 \
  go run ./cmd/nodo

# Nodo 3
NODO_ID=3 HTTP_PORT=8082 RPC_PORT=5002 \
  PEERS=1=localhost:5000,2=localhost:5001 \
  SEED=localhost:5000 \
  QUORUM_N=3 QUORUM_W=2 QUORUM_R=2 \
  go run ./cmd/nodo
```

### Docker Compose (3 nodos)

```bash
make build
make run
make status
make logs
make stop
```

## Pruebas manuales

### Ver estado y convergencia Gossip

```bash
# Inmediatamente tras arrancar
curl http://localhost:8080/estado
# miembros: 1 (solo el mismo)

# Tras ~5-10 segundos (anti-entropia converge)
curl http://localhost:8080/estado
# miembros: 3 (los tres nodos se conocen)
```

### Escribir y leer con quorum (W=2, R=2)

```bash
# Escritura (quorum W=2: necesita 2 confirmaciones)
curl -X PUT http://localhost:8081/datos/temperatura \
  -H "Content-Type: application/json" \
  -d '{"valor":"25"}'

# Lectura (quorum R=2: consulta 2 réplicas y devuelve la más reciente)
curl http://localhost:8081/datos/temperatura
```

### Tolerancia a fallos (caída de 1 de 3 nodos)

```bash
# Detener el nodo 3 (Ctrl+C en su terminal, o kill del proceso)
# Con N=3 W=2 R=2, caer 1 nodo deja 2 vivos: W=2 y R=2 se cumplen.

# Escribir desde el nodo 1 — sigue funcionando
curl -X PUT http://localhost:8081/datos/humedad \
  -H "Content-Type: application/json" -d '{"valor":"60"}'
curl http://localhost:8081/datos/humedad
# Devuelve 200 con el valor.

# Si caen 2 nodos (queda 1 vivo): W=2 no se cumple
# curl devuelve 503 "quorum de escritura no alcanzado"
# curl de lectura devuelve 503 "quorum de lectura no alcanzado"
```

### Observar read-repair en logs

```bash
# 1) Escribir un valor (llega a 2 de 3 réplicas)
curl -X PUT http://localhost:8081/datos/presion \
  -H "Content-Type: application/json" -d '{"valor":"101"}'

# 2) Detener el nodo 2 (manteniendo nodos 1 y 3 vivos)
# 3) Sobrescribir el valor (solo nodos 1 y 3 lo reciben, nodo 2 no)
curl -X PUT http://localhost:8081/datos/presion \
  -H "Content-Type: application/json" -d '{"valor":"102"}'

# 4) Volver a levantar el nodo 2 (su réplica quedó con valor="101")
# 5) Leer — el coordinador detecta timestamp menor en nodo 2 y lo repara:
curl http://localhost:8081/datos/presion
# En el log del nodo 2 debería verse:
#   [STORE 2] Read-repair presion=102 (ts=...)
```

## Requisitos completados

- [x] TODO 1-11: Store local, mensajes RPC, ServicioQuorum con RPC y coordinadores (`pkg/replicacion/quorum.go`)
- [x] TODO 12-15: Nodo HTTP + RPC + anti-entropia (`cmd/nodo/main.go`)
- [x] Docker Compose con 3 nodos

## Captura de ejecución

A continuación se demuestra el correcto funcionamiento del datastore replicado, la convergencia del protocolo Gossip y la tolerancia a fallos mediante quórums (N=3, W=2, R=2).

### 1. Inicialización del Clúster
Levantamos los tres contenedores utilizando Docker Compose y verificamos en los logs que los nodos están escuchando correctamente en sus puertos HTTP y RPC asignados.

![Levantando contenedores](imagenes/1-make_run.png)
*Ejecución de `make run` para iniciar la red y los nodos.*

![Logs de inicialización](imagenes/2-make_logs.png)
*Los tres nodos inicializan sus servicios sin errores.*

### 2. Convergencia de Membresía (Gossip)
Consultamos el estado del Nodo 1. Gracias al proceso de anti-entropía en segundo plano, el nodo ya reconoce a los otros dos pares en su lista de miembros y expone la configuración del quórum.

![Estado del Nodo 1](imagenes/3-curl1.png)
*El JSON de respuesta confirma la convergencia del clúster.*

### 3. Escritura y Lectura con Quórum
Realizamos una operación de escritura (PUT) en el Nodo 2 y una lectura (GET) desde el Nodo 3. Al estar los 3 nodos vivos, se alcanza sin problemas el quórum de escritura (W=2) y lectura (R=2).

![Escritura exitosa](imagenes/4-curl2.png)
*Escritura de la clave `temperatura` a través del Nodo 2.*

![Lectura exitosa](imagenes/5-curl3.png)
*Lectura exitosa de la clave `temperatura` a través del Nodo 3.*

### 4. Tolerancia a Fallos (Caída de 1 Nodo)
Simulamos la caída del Nodo 3. Como nuestro esquema requiere 2 confirmaciones (W=2, R=2) y quedan 2 nodos vivos (Nodo 1 y Nodo 2), el sistema debe seguir operando con normalidad.

![Detención del Nodo 3](imagenes/6-curl4-humedad.png)
*Se detiene el contenedor del Nodo 3.*

![Escritura con 1 nodo caído](imagenes/7-curl5-humedad.png)
*Se escribe la clave `humedad` desde el Nodo 1. La operación es exitosa porque el quórum W=2 se cumple con los nodos restantes.*

### 5. Fallo Catastrófico (Caída de 2 Nodos)
Ahora detenemos también el Nodo 2. Quedando únicamente el Nodo 1 activo, es matemáticamente imposible alcanzar los quórums de lectura y escritura configurados. El sistema se protege y rechaza las operaciones.

![Detención del Nodo 2](imagenes/8-curl6-humedad.png)
*Se detiene el contenedor del Nodo 2, dejando solo 1 nodo vivo en la red.*

![Fallo por falta de quórum en escritura](imagenes/9-curl7-humedad.png)
*Al intentar escribir la clave `humedad`, el coordinador devuelve error 503 indicando que no se alcanzó el quórum de escritura.*

![Fallo por falta de quórum en lectura](imagenes/10-curl8-humedad.png)
*Al intentar leer, el sistema devuelve error 503 protegiendo la consistencia de los datos por falta de quórum de lectura.*


### 6. Reparación en Lectura (Read-Repair)
Para demostrar la capacidad de auto-sanación del sistema, forzamos la desincronización de un nodo y observamos cómo el coordinador resuelve la inconsistencia durante una lectura.

![Escritura inicial](imagenes/11-curl9-presion.png)
*Paso 1: Escribimos el valor `101` en la clave `presion`. Al estar los 3 nodos activos, todos reciben la actualización.*

![Desconexión y sobrescritura](imagenes/12-curl10-presion.png)
*Pasos 2 y 3: Detenemos el Nodo 2 simulando una caída. Luego, sobrescribimos el valor de `presion` a `102` a través del coordinador (Nodo 1). La escritura es exitosa (W=2 se cumple con los nodos 1 y 3), pero el Nodo 2 queda desactualizado con el valor `101`.*

![Reconexión del Nodo 2](imagenes/13-curl11-presion.png)
*Paso 4: Volvemos a levantar el contenedor del Nodo 2. El nodo reinicia, pero su almacenamiento local sigue obsoleto.*

![Nodo 2 levantado](imagenes/14-curl12-presion.png)
*Se verifica en los logs que el Nodo 2 está nuevamente en línea y escuchando peticiones.*

![Lectura y reparación automática](imagenes/15-curl13-presion.png)
*Paso 5: Realizamos una lectura (GET) de la clave `presion` consultando al Nodo 1. El coordinador detecta que el timestamp del Nodo 2 es más antiguo que el del Nodo 3 y devuelve el valor más reciente (`102`). Simultáneamente, dispara un proceso asíncrono vía RPC para actualizar al Nodo 2. En la terminal de logs se observa claramente la ejecución del `Read-repair`.*