# OpenSky Flight Data Streaming Platform

![License](https://img.shields.io/badge/license-MIT-blue.svg)
![Node.js](https://img.shields.io/badge/node.js-23.x-green.svg)
![Kafka](https://img.shields.io/badge/kafka-3.9.0-black.svg)
![Kubernetes](https://img.shields.io/badge/kubernetes-1.28+-blue.svg)
![KEDA](https://img.shields.io/badge/KEDA-2.x-orange.svg)
![Strimzi](https://img.shields.io/badge/Strimzi-0.35.1-red.svg)

> **Plataforma de streaming de datos de vuelos en tiempo real con arquitectura hexagonal, event-driven y auto-escalamiento basado en KEDA**

Una solución cloud-native de nivel empresarial que implementa un pipeline completo de ingesta, procesamiento y distribución de datos de vuelos provenientes de la API pública de OpenSky Network, utilizando Apache Kafka como backbone de mensajería y desplegada en Kubernetes con capacidades avanzadas de auto-escalamiento y observabilidad.

---

## 📋 Tabla de Contenidos

- [Descripción General](#-descripción-general)
- [Arquitectura](#-arquitectura)
- [Objetivos del Proyecto](#-objetivos-del-proyecto)
- [Stack Tecnológico](#-stack-tecnológico)
- [Requisitos Previos](#-requisitos-previos)
- [Guía de Instalación](#-guía-de-instalación)
  - [Entorno Local con Docker Compose](#entorno-local-con-docker-compose)
  - [Despliegue en Kubernetes](#despliegue-en-kubernetes)
- [Configuración](#-configuración)
- [Arquitectura Hexagonal](#-arquitectura-hexagonal)
- [Auto-escalamiento con KEDA](#-auto-escalamiento-con-keda)
- [Observabilidad y Monitoreo](#-observabilidad-y-monitoreo)
- [Pruebas y Validación](#-pruebas-y-validación)
- [Troubleshooting](#-troubleshooting)
- [Mejores Prácticas](#-mejores-prácticas)
- [Roadmap y Extensibilidad](#-roadmap-y-extensibilidad)
- [Contribuciones](#-contribuciones)
- [Licencia](#-licencia)

---

## 🚀 Descripción General

Este proyecto implementa una **plataforma de procesamiento de datos de vuelos en tiempo real** que consume información de la API de OpenSky Network y la procesa mediante una arquitectura event-driven basada en Apache Kafka. La solución está diseñada siguiendo principios de **Clean Architecture** y el patrón de **Arquitectura Hexagonal (Ports & Adapters)**, garantizando alta cohesión, bajo acoplamiento y facilidad de mantenimiento.

### Características Principales

- **Arquitectura Hexagonal**: Separación clara entre lógica de negocio e infraestructura
- **Event-Driven Architecture**: Comunicación asíncrona mediante eventos Kafka
- **Auto-escalamiento Inteligente**: KEDA escala consumidores basándose en lag de Kafka
- **Cloud-Native**: Diseñado específicamente para Kubernetes
- **Alta Disponibilidad**: Cluster Kafka con 3 brokers y replicación de datos
- **Observabilidad**: Integración completa con Prometheus, Grafana y alertas
- **Resiliencia**: Manejo robusto de errores, backoff exponencial y graceful shutdown
- **Producción-Ready**: Health checks, resource limits, idempotencia y logging estructurado

---

## 🏗️ Arquitectura

### Arquitectura de Alto Nivel

```mermaid
graph TB
    subgraph "External Services"
        OSA[OpenSky Network API<br/>Public REST API]
    end

    subgraph "Kubernetes Cluster - Namespace: opensky"
        subgraph "Producer Layer"
            PROD1[Producer Pod 1<br/>Node.js]
            PROD2[Producer Pod 2<br/>Node.js]
            PROD3[Producer Pod 3<br/>Node.js]
            KEDA_P[KEDA ScaledObject<br/>CPU Trigger 70%]
        end

        subgraph "Message Broker - Strimzi Kafka Cluster"
            ZK1[Zookeeper 1]
            ZK2[Zookeeper 2]
            ZK3[Zookeeper 3]
            KB1[Kafka Broker 1]
            KB2[Kafka Broker 2]
            KB3[Kafka Broker 3]
            TOPIC[Topic: flight-states<br/>12 partitions | RF=3]
        end

        subgraph "Consumer Layer"
            CONS1[Consumer Pod 1<br/>Node.js]
            CONS2[Consumer Pod 2<br/>Node.js]
            CONS3[Consumer Pod ...]
            CONS10[Consumer Pod 10<br/>Node.js]
            KEDA_C[KEDA ScaledObject<br/>Kafka Lag Trigger]
        end

        subgraph "Observability Stack - Namespace: monitoring"
            PROM[Prometheus<br/>Metrics Storage]
            GRAF[Grafana<br/>Visualization]
            ALERT[AlertManager<br/>Notifications]
        end

        CM[ConfigMap<br/>opensky-config]
        SEC[Secret<br/>opensky-secret]
    end

    OSA -->|HTTP GET /states/all<br/>Every 60s| PROD1
    OSA -->|Rate Limit: 10s/req| PROD2
    OSA -->|Backoff on 429| PROD3

    CM -.->|Config| PROD1
    CM -.->|Config| CONS1
    SEC -.->|Secrets| PROD1

    PROD1 -->|Publish Messages<br/>Compression: GZIP| TOPIC
    PROD2 -->|Idempotent Producer| TOPIC
    PROD3 -->|Partitioning by icao24| TOPIC

    KB1 -.->|Replication| KB2
    KB2 -.->|Replication| KB3
    KB3 -.->|Replication| KB1

    ZK1 -.->|Coordination| KB1
    ZK2 -.->|Coordination| KB2
    ZK3 -.->|Coordination| KB3

    TOPIC -->|Consumer Group:<br/>opensky-consumers| CONS1
    TOPIC -->|Batch Size: 100<br/>Partition Assignment| CONS2
    TOPIC -->|Auto-commit: false| CONS3
    TOPIC -->|Max Parallel: 10| CONS10

    KEDA_P -.->|Scale 1-3 Replicas| PROD1
    KEDA_C -.->|Scale 1-10 Replicas<br/>Lag Threshold: 100| CONS1

    PROD1 -->|Metrics<br/>:8080/metrics| PROM
    CONS1 -->|Metrics<br/>:8080/metrics| PROM
    KB1 -->|JMX Metrics| PROM

    PROM -->|Query Data| GRAF
    PROM -->|Trigger Rules| ALERT

    style OSA fill:#e1f5ff
    style TOPIC fill:#fff4e6
    style KEDA_P fill:#ffe6f0
    style KEDA_C fill:#ffe6f0
    style PROM fill:#e8f5e9
    style GRAF fill:#e8f5e9
```

### Flujo de Datos End-to-End

```mermaid
sequenceDiagram
    autonumber
    participant OSN as OpenSky Network API
    participant PROD as Producer Service
    participant KBR as Kafka Broker
    participant CONS as Consumer Service
    participant REPO as Repository<br/>(Console/DB)
    participant KEDA as KEDA Autoscaler

    Note over PROD: Scheduled Task (60s interval)

    PROD->>PROD: Check rate limit<br/>(Min 10s between requests)
    PROD->>OSN: GET /states/all

    alt API Rate Limit (429)
        OSN-->>PROD: 429 Too Many Requests
        PROD->>PROD: Exponential backoff<br/>(2^n * baseInterval)
        PROD->>OSN: Retry after backoff
    end

    OSN-->>PROD: 200 OK + Flight States JSON

    PROD->>PROD: Parse & Transform<br/>to FlightState entities
    PROD->>PROD: Filter valid positions<br/>(lat/lon not null)

    loop For each flight state
        PROD->>KBR: Publish to topic<br/>Key: icao24<br/>Compression: GZIP
        Note right of KBR: Partitioning by key<br/>Replication Factor: 3
    end

    PROD->>PROD: Log success metrics

    Note over KEDA: Monitor Kafka lag every 15s

    KEDA->>KBR: Query consumer lag

    alt Lag > 100 messages
        KEDA->>CONS: Scale up replicas<br/>(max 10 pods)
    else Lag < threshold
        KEDA->>CONS: Scale down replicas<br/>(min 1 pod)
    end

    KBR->>CONS: Poll messages<br/>(batch size: 100)

    CONS->>CONS: Deserialize JSON<br/>to FlightState
    CONS->>CONS: Calculate end-to-end latency
    CONS->>CONS: Batch processing<br/>(flush every 5s)

    CONS->>REPO: Save flight states<br/>(currently console output)
    REPO-->>CONS: Acknowledge

    CONS->>KBR: Commit offsets<br/>(manual commit)

    CONS->>CONS: Log processing statistics
```

### Arquitectura de Capas - Hexagonal Pattern

```mermaid
graph LR
    subgraph "PRODUCER SERVICE"
        subgraph "Interfaces Layer (Entry Points)"
            CLI_P[CLI Interface]
            HTTP_P[HTTP Health Server<br/>:8080]
            CRON_P[Cron Scheduler<br/>60s interval]
        end

        subgraph "Application Layer"
            FDS[FlightDataService<br/>Use Cases & Orchestration]
        end

        subgraph "Domain Layer (Core)"
            ENTITY_P[FlightState Entity]
            PORT_PROV[Port: FlightDataProvider]
            PORT_PUB[Port: FlightDataPublisher]
        end

        subgraph "Infrastructure Layer (Adapters)"
            OSA_ADP[OpenSkyApiAdapter<br/>implements Provider]
            KAFKA_PROD[KafkaProducerAdapter<br/>implements Publisher]
            CONFIG_P[Config: API & Kafka]
        end

        CRON_P --> FDS
        CLI_P --> FDS
        HTTP_P -.->|Health Check| FDS

        FDS --> PORT_PROV
        FDS --> PORT_PUB
        FDS --> ENTITY_P

        PORT_PROV -.->|implements| OSA_ADP
        PORT_PUB -.->|implements| KAFKA_PROD

        OSA_ADP --> CONFIG_P
        KAFKA_PROD --> CONFIG_P
    end

    subgraph "CONSUMER SERVICE"
        subgraph "Interfaces Layer"
            CLI_C[CLI Interface<br/>Commands]
        end

        subgraph "Application Layer "
            FDPS[FlightDataProcessingService<br/>Batch Processing Logic]
        end

        subgraph "Domain Layer"
            ENTITY_C[FlightState Entity]
            PORT_CONS[Port: FlightDataConsumer]
            PORT_REPO[Port: FlightDataRepository]
        end

        subgraph "Infrastructure Layer"
            KAFKA_CONS[KafkaConsumerAdapter<br/>implements Consumer]
            CONSOLE_REPO[ConsoleRepositoryAdapter<br/>implements Repository]
            CONFIG_C[Config: Kafka]
        end

        CLI_C --> FDPS

        FDPS --> PORT_CONS
        FDPS --> PORT_REPO
        FDPS --> ENTITY_C

        PORT_CONS -.->|implements| KAFKA_CONS
        PORT_REPO -.->|implements| CONSOLE_REPO

        KAFKA_CONS --> CONFIG_C
        CONSOLE_REPO --> CONFIG_C
    end

    OSA_ADP -->|HTTP REST| EXT_API[OpenSky Network API]
    KAFKA_PROD -->|KafkaJS Protocol| KAFKA_CLUSTER[Kafka Cluster]
    KAFKA_CONS -->|KafkaJS Protocol| KAFKA_CLUSTER

    style ENTITY_P fill:#fff4e6
    style ENTITY_C fill:#fff4e6
    style PORT_PROV fill:#e3f2fd
    style PORT_PUB fill:#e3f2fd
    style PORT_CONS fill:#e3f2fd
    style PORT_REPO fill:#e3f2fd
    style OSA_ADP fill:#e8f5e9
    style KAFKA_PROD fill:#e8f5e9
    style KAFKA_CONS fill:#e8f5e9
    style CONSOLE_REPO fill:#e8f5e9
```

---

## 🎯 Objetivos del Proyecto

### Objetivos Técnicos

1. **Modernización de Aplicaciones**: Migración de arquitecturas monolíticas a microservicios cloud-native
2. **Event-Driven Architecture**: Implementar comunicación asíncrona desacoplada mediante eventos
3. **Clean Architecture**: Aplicar principios de arquitectura hexagonal para garantizar testabilidad y mantenibilidad
4. **Escalabilidad Elástica**: Lograr auto-escalamiento dinámico basado en métricas de negocio (Kafka lag)
5. **Observabilidad**: Implementar stack completo de monitoreo, métricas y alertas
6. **Resiliencia**: Diseñar sistemas tolerantes a fallos con recuperación automática

### Objetivos de Aprendizaje

- Dominar patrones de arquitectura hexagonal (Ports & Adapters)
- Implementar soluciones event-driven con Apache Kafka
- Configurar y operar Kafka en Kubernetes usando Strimzi Operator
- Utilizar KEDA para auto-escalamiento basado en eventos
- Diseñar sistemas observables con Prometheus y Grafana
- Aplicar mejores prácticas de desarrollo cloud-native

### Casos de Uso

- **Ingesta de datos en tiempo real** desde APIs públicas con rate limiting
- **Procesamiento distribuido** de grandes volúmenes de eventos
- **Escalamiento automático** basado en carga de trabajo
- **Monitoreo proactivo** con alertas para garantizar SLAs

---

## 🛠️ Stack Tecnológico

### Runtime & Lenguajes

| Tecnología | Versión | Propósito |
|------------|---------|-----------|
| **Node.js** | 23.x (Alpine 3.21) | Runtime JavaScript para microservicios |
| **JavaScript ES6+** | ES Modules | Lenguaje de implementación |

### Frameworks & Bibliotecas

#### Core Dependencies

| Librería | Versión | Uso |
|----------|---------|-----|
| **KafkaJS** | ^2.2.4 | Cliente Kafka nativo para Node.js |
| **Winston** | ^3.11.0 | Logging estructurado en formato JSON |
| **Axios** | ^1.6.2 | Cliente HTTP para consumir OpenSky API |
| **node-cron** | ^3.0.3 | Programación de tareas periódicas |
| **dotenv** | ^16.3.1 | Gestión de variables de entorno |

#### Development Tools

| Herramienta | Versión | Uso |
|-------------|---------|-----|
| **Jest** | ^29.7.0 | Framework de testing unitario/integración |
| **Nodemon** | ^3.0.1+ | Hot-reload durante desarrollo |

### Infraestructura Cloud-Native

| Componente | Versión | Descripción |
|------------|---------|-------------|
| **Kubernetes** | 1.28+ | Plataforma de orquestación de contenedores |
| **Docker** | Latest | Containerización de aplicaciones |
| **Strimzi** | 0.35.1 | Operador de Kafka para Kubernetes |
| **Apache Kafka** | 3.9.0 | Sistema de mensajería distribuida |
| **Apache Zookeeper** | 3.8.x | Coordinación de cluster Kafka |
| **KEDA** | 2.x | Kubernetes Event Driven Autoscaling |

### Observabilidad

| Herramienta | Uso |
|-------------|-----|
| **Prometheus** | Recolección y almacenamiento de métricas |
| **Grafana** | Visualización de métricas y dashboards |
| **AlertManager** | Gestión de alertas y notificaciones |

### APIs Externas

| API | Propósito |
|-----|-----------|
| **OpenSky Network API** | Datos de vuelos en tiempo real (REST público) |

---

## 📦 Requisitos Previos

### Para Desarrollo Local (Docker Compose)

- **Docker**: ^20.10.x
- **Docker Compose**: ^2.0.x
- **Node.js**: ^23.x (opcional, para desarrollo sin Docker)
- **npm**: ^10.x (opcional)

### Para Despliegue en Kubernetes

#### Herramientas CLI

```bash
# kubectl - Cliente de Kubernetes
kubectl version --client

# Helm - Gestor de paquetes para Kubernetes
helm version

# (Opcional) k9s - Terminal UI para Kubernetes
k9s version
```

#### Cluster Kubernetes

- **Kubernetes**: v1.28 o superior
- **Acceso con kubectl** configurado (`~/.kube/config`)
- **Permisos**: Administrador del namespace `opensky`

#### Recursos Mínimos del Cluster

| Componente | CPU | Memoria | Storage |
|------------|-----|---------|---------|
| Zookeeper (3 pods) | 1.5 cores | 3 GB | 15 GB |
| Kafka (3 brokers) | 3 cores | 6 GB | 30 GB |
| Producer (1-3 pods) | 0.25-3 cores | 0.25-1.5 GB | - |
| Consumer (1-10 pods) | 0.25-10 cores | 0.25-5 GB | - |
| **Total estimado** | **~5-18 cores** | **~10-16 GB** | **45 GB** |

#### Operadores y Componentes

1. **Strimzi Kafka Operator** instalado
2. **KEDA** instalado
3. **Prometheus Operator** (opcional, para monitoreo avanzado)

---

## 📥 Guía de Instalación

### Entorno Local con Docker Compose

Ideal para desarrollo, pruebas locales y familiarización con el sistema.

#### 1. Clonar el Repositorio

```bash
git clone https://github.com/tu-usuario/hexagonal-keda-strimzi.git
cd hexagonal-keda-strimzi
```

#### 2. Configurar Variables de Entorno (Opcional)

Puedes crear archivos `.env` en cada servicio para personalizar configuración:

**opensky-producer/.env**
```bash
# Kafka Configuration
KAFKA_BROKERS=kafka:9092
KAFKA_FLIGHT_TOPIC=flight-states
KAFKA_CLIENT_ID=opensky-producer

# OpenSky API Configuration
OPENSKY_REQUEST_INTERVAL=60000  # 60 segundos
OPENSKY_API_TIMEOUT=10000       # 10 segundos
OPENSKY_API_URL=https://opensky-network.org/api

# Logging
LOG_LEVEL=info
NODE_ENV=development
```

**opensky-consumer/.env**
```bash
# Kafka Configuration
KAFKA_BROKERS=kafka:9092
KAFKA_FLIGHT_TOPIC=flight-states
KAFKA_CLIENT_ID=opensky-consumer
KAFKA_GROUP_ID=opensky-consumers

# Processing Configuration
BATCH_SIZE=100
PROCESS_CONCURRENCY=4
KAFKA_AUTO_COMMIT=false
IDEMPOTENCY_ENABLED=true

# Logging
LOG_LEVEL=info
NODE_ENV=development
```

#### 3. Iniciar el Stack Completo

```bash
cd kubernetes
docker-compose -f docker-compose-testing-local.yml up -d
```

Esto iniciará:
- Zookeeper (puerto 2181)
- Kafka broker (puerto 9092)
- Producer service
- Consumer service
- Inicializador de topic `flight-states`

#### 4. Verificar Estado de los Servicios

```bash
# Ver logs de todos los servicios
docker-compose -f docker-compose-testing-local.yml logs -f

# Ver solo producer
docker-compose -f docker-compose-testing-local.yml logs -f opensky-producer

# Ver solo consumer
docker-compose -f docker-compose-testing-local.yml logs -f opensky-consumer

# Verificar salud del cluster Kafka
docker-compose -f docker-compose-testing-local.yml exec kafka \
  kafka-topics.sh --bootstrap-server localhost:9092 --list
```

#### 5. Monitorear Mensajes en Kafka

```bash
# Consumir mensajes del topic (ver datos en tiempo real)
docker-compose -f docker-compose-testing-local.yml exec kafka \
  kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic flight-states \
  --from-beginning \
  --max-messages 10
```

#### 6. Detener el Stack

```bash
docker-compose -f docker-compose-testing-local.yml down

# Eliminar también los volúmenes (datos persistidos)
docker-compose -f docker-compose-testing-local.yml down -v
```

---

### Despliegue en Kubernetes

Despliegue completo en cluster Kubernetes con alta disponibilidad, auto-escalamiento y monitoreo.

#### Fase 1: Preparación del Cluster

##### 1.1. Crear Namespace

```bash
kubectl apply -f kubernetes/namespace-proyecto.yaml

# Verificar creación
kubectl get namespace opensky
```

##### 1.2. Configurar Variables de Entorno

```bash
kubectl apply -f kubernetes/configmap-proyecto.yaml
kubectl apply -f kubernetes/secret-proyecto.yaml

# Verificar ConfigMap
kubectl get configmap opensky-config -n opensky -o yaml

# Verificar Secret (valores base64)
kubectl get secret opensky-secret -n opensky -o yaml
```

#### Fase 2: Instalación de Strimzi Kafka Operator

##### 2.1. Agregar Repositorio Helm de Strimzi

```bash
helm repo add strimzi https://strimzi.io/charts/
helm repo update
```

##### 2.2. Instalar Strimzi Operator

```bash
helm install strimzi-kafka-operator strimzi/strimzi-kafka-operator \
  --namespace opensky \
  --version 0.35.1 \
  --values kubernetes/strimzi-values.yaml \
  --create-namespace
```

##### 2.3. Verificar Instalación del Operador

```bash
# Ver pods del operador
kubectl get pods -n opensky -l name=strimzi-cluster-operator

# Ver logs del operador
kubectl logs -n opensky -l name=strimzi-cluster-operator -f

# Verificar CRDs instaladas
kubectl get crd | grep kafka
```

Deberías ver CRDs como:
- `kafkas.kafka.strimzi.io`
- `kafkatopics.kafka.strimzi.io`
- `kafkausers.kafka.strimzi.io`

#### Fase 3: Despliegue de Kafka Cluster

##### 3.1. Crear Cluster Kafka

```bash
kubectl apply -f kubernetes/kafka-cluster.yaml

# Monitorear creación del cluster (tarda 3-5 minutos)
kubectl get kafka -n opensky -w
```

**Esperado**: Estado `READY` cuando todos los pods estén corriendo.

##### 3.2. Verificar Pods de Kafka y Zookeeper

```bash
# Ver todos los pods relacionados con Kafka
kubectl get pods -n opensky

# Deberías ver:
# - opensky-cluster-zookeeper-0/1/2 (3 pods)
# - opensky-cluster-kafka-0/1/2 (3 pods)
# - opensky-cluster-entity-operator-xxxxx (1 pod)
```

##### 3.3. Exponer Kafka Externamente (Opcional)

```bash
kubectl apply -f kubernetes/strimzi-expose-kafka.yaml

# Obtener NodePort para acceso externo
kubectl get svc opensky-cluster-kafka-external-bootstrap -n opensky
```

##### 3.4. Crear Topic de Vuelos

```bash
kubectl apply -f kubernetes/kafka-topic.yaml

# Verificar creación del topic
kubectl get kafkatopic -n opensky

# Describir configuración del topic
kubectl describe kafkatopic flight-states -n opensky
```

#### Fase 4: Despliegue de Aplicaciones

##### 4.1. Desplegar Producer

```bash
kubectl apply -f kubernetes/producer-deployment.yaml

# Verificar deployment
kubectl get deployment opensky-producer -n opensky

# Ver pods
kubectl get pods -n opensky -l app=opensky-producer

# Ver logs
kubectl logs -n opensky -l app=opensky-producer -f --tail=50
```

##### 4.2. Desplegar Consumer

```bash
kubectl apply -f kubernetes/consumer-deployment.yaml

# Verificar deployment
kubectl get deployment opensky-consumer -n opensky

# Ver pods
kubectl get pods -n opensky -l app=opensky-consumer

# Ver logs
kubectl logs -n opensky -l app=opensky-consumer -f --tail=50
```

##### 4.3. Exponer Producer (Health Check Endpoint)

```bash
kubectl apply -f kubernetes/expose-opensky-producer.yaml

# Obtener endpoint del servicio
kubectl get svc opensky-producer-service -n opensky

# Probar health check (si es NodePort)
curl http://<NODE_IP>:<NODE_PORT>/health
```

#### Fase 5: Configurar KEDA Autoscaling

##### 5.1. Instalar KEDA (si no está instalado)

```bash
# Agregar repositorio Helm de KEDA
helm repo add kedacore https://kedacore.github.io/charts
helm repo update

# Instalar KEDA
helm install keda kedacore/keda --namespace keda --create-namespace

# Verificar instalación
kubectl get pods -n keda
```

##### 5.2. Aplicar KEDA Scalers

**Producer Scaler (basado en CPU):**
```bash
kubectl apply -f kubernetes/keda-opensky-producer-scaler.yaml

# Verificar ScaledObject
kubectl get scaledobject -n opensky opensky-producer-scaler

# Ver HPA generada automáticamente por KEDA
kubectl get hpa -n opensky
```

**Consumer Scaler (basado en Kafka lag):**
```bash
kubectl apply -f kubernetes/keda-opensky-consumer-scaler.yaml

# Verificar ScaledObject
kubectl get scaledobject -n opensky opensky-consumer-scaler

# Monitorear auto-escalamiento
watch kubectl get pods -n opensky -l app=opensky-consumer
```

##### 5.3. Verificar Triggers de KEDA

```bash
# Ver detalles del scaler de consumer
kubectl describe scaledobject opensky-consumer-scaler -n opensky

# Ver eventos de auto-escalamiento
kubectl get events -n opensky --sort-by='.lastTimestamp' | grep -i scaled
```

#### Fase 6: Monitoreo y Observabilidad

##### 6.1. Configurar Prometheus ServiceMonitor

```bash
kubectl apply -f kubernetes/opensky-producer-monitor.yaml

# Verificar ServiceMonitor (requiere Prometheus Operator)
kubectl get servicemonitor -n opensky
```

##### 6.2. Aplicar Reglas de Alertas

```bash
kubectl apply -f kubernetes/opensky-keda-alerts.yaml

# Verificar PrometheusRule
kubectl get prometheusrule -n opensky
```

##### 6.3. Instalar Grafana Dashboards

```bash
# Aplicar ConfigMap con dashboard JSON
kubectl apply -f kubernetes/opensky-grafana-dashboard.yaml

# Si usas Grafana operator, los dashboards se cargarán automáticamente
# De lo contrario, importar manualmente desde el ConfigMap
```

##### 6.4. Acceder a Grafana

```bash
# Port-forward a Grafana (si está en namespace monitoring)
kubectl port-forward -n monitoring svc/grafana 3000:3000

# Abrir en navegador: http://localhost:3000
# Importar dashboards desde kubernetes/opensky-kafka-dashboard.json
```

#### Fase 7: Validación del Despliegue

##### 7.1. Verificar Todo el Stack

```bash
# Ver todos los recursos en el namespace
kubectl get all -n opensky

# Ver estado resumido
kubectl get pods,svc,deployments,scaledobjects,kafkas,kafkatopics -n opensky
```

##### 7.2. Probar Flujo End-to-End

```bash
# 1. Ver logs del producer (debe estar obteniendo datos de OpenSky)
kubectl logs -n opensky -l app=opensky-producer --tail=100

# 2. Ver mensajes en Kafka
kubectl exec -n opensky opensky-cluster-kafka-0 -it -- \
  bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic flight-states \
  --from-beginning \
  --max-messages 5

# 3. Ver logs del consumer (debe estar procesando mensajes)
kubectl logs -n opensky -l app=opensky-consumer --tail=100
```

##### 7.3. Probar Auto-escalamiento

**Generar carga para escalar consumidores:**
```bash
# Escalar producer temporalmente para generar más mensajes
kubectl scale deployment opensky-producer -n opensky --replicas=3

# Observar auto-escalamiento de consumers
watch kubectl get pods -n opensky -l app=opensky-consumer

# Ver métricas de lag de Kafka
kubectl exec -n opensky opensky-cluster-kafka-0 -it -- \
  bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group opensky-consumers \
  --describe

# Volver a escala normal
kubectl scale deployment opensky-producer -n opensky --replicas=1
```

---

## ⚙️ Configuración

### Variables de Entorno - Producer

| Variable | Valor por Defecto | Descripción |
|----------|-------------------|-------------|
| `KAFKA_BROKERS` | `opensky-cluster-kafka-bootstrap.opensky.svc:9092` | Lista de brokers Kafka |
| `KAFKA_FLIGHT_TOPIC` | `flight-states` | Nombre del topic de destino |
| `KAFKA_CLIENT_ID` | `opensky-producer` | Identificador del cliente Kafka |
| `OPENSKY_REQUEST_INTERVAL` | `60000` | Intervalo entre requests a API (ms) |
| `OPENSKY_API_TIMEOUT` | `10000` | Timeout de requests HTTP (ms) |
| `OPENSKY_API_URL` | `https://opensky-network.org/api` | URL base de la API |
| `USE_DYNAMIC_SCHEDULING` | `true` | Habilitar backoff dinámico |
| `LOG_LEVEL` | `info` | Nivel de logging (debug, info, warn, error) |
| `NODE_ENV` | `production` | Entorno de ejecución |
| `NODE_OPTIONS` | `--max-old-space-size=1024` | Límite de memoria heap Node.js |
| `METRICS_ENABLED` | `true` | Habilitar endpoint de métricas |
| `HEALTH_STATUS_FILE` | `/app/health/status` | Ruta del archivo de health check |

### Variables de Entorno - Consumer

| Variable | Valor por Defecto | Descripción |
|----------|-------------------|-------------|
| `KAFKA_BROKERS` | `opensky-cluster-kafka-bootstrap.opensky.svc:9092` | Lista de brokers Kafka |
| `KAFKA_FLIGHT_TOPIC` | `flight-states` | Nombre del topic a consumir |
| `KAFKA_CLIENT_ID` | `opensky-consumer` | Identificador del cliente Kafka |
| `KAFKA_GROUP_ID` | `opensky-consumers` | Grupo de consumidores |
| `KAFKA_AUTO_COMMIT` | `false` | Auto-commit de offsets |
| `BATCH_SIZE` | `100` | Tamaño del batch de procesamiento |
| `PROCESS_CONCURRENCY` | `4` | Número de workers concurrentes |
| `IDEMPOTENCY_ENABLED` | `true` | Habilitar procesamiento idempotente |
| `MAX_PROCESSING_TIME_MS` | `5000` | Timeout máximo de procesamiento |
| `LOG_LEVEL` | `info` | Nivel de logging |

### Configuración de Kafka (KafkaJS)

**Producer Config:**
```javascript
{
  clientId: 'opensky-producer',
  brokers: ['kafka:9092'],
  connectionTimeout: 10000,
  requestTimeout: 30000,
  retry: {
    initialRetryTime: 100,
    retries: 8
  },
  producer: {
    allowAutoTopicCreation: true,
    idempotent: true,
    createPartitioner: DefaultPartitioner,
    maxInFlightRequests: 5,
    compression: CompressionTypes.GZIP
  }
}
```

**Consumer Config:**
```javascript
{
  groupId: 'opensky-consumers',
  sessionTimeout: 30000,
  heartbeatInterval: 3000,
  maxWaitTimeInMs: 1000,
  maxBytesPerPartition: 1048576, // 1MB
  autoCommit: false,
  autoCommitInterval: 5000
}
```

### Configuración de Topic Kafka

| Parámetro | Valor | Justificación |
|-----------|-------|---------------|
| **Particiones** | 12 | Alta paralelización para consumidores |
| **Replication Factor** | 3 | Alta disponibilidad y durabilidad |
| **min.insync.replicas** | 2 | Garantía de escritura en al menos 2 réplicas |
| **Retención** | 24 horas | Balance entre storage y replay capacity |
| **Cleanup Policy** | delete | Eliminación automática de mensajes antiguos |
| **Compression Type** | producer | Delegar compresión al producer (GZIP) |

---

## 🔷 Arquitectura Hexagonal

### Principios Fundamentales

La **Arquitectura Hexagonal** (también conocida como Ports & Adapters) separa la lógica de negocio del dominio de los detalles de implementación de infraestructura. Este proyecto implementa este patrón de forma rigurosa en ambos microservicios.

### Estructura de Capas

```
┌─────────────────────────────────────────────────┐
│         INTERFACES LAYER (Primary Adapters)     │
│  - CLI Interface                                │
│  - HTTP Server (Health checks)                  │
│  - Cron Scheduler (Producer)                    │
└───────────────────┬─────────────────────────────┘
                    │
┌───────────────────▼─────────────────────────────┐
│         APPLICATION LAYER (Use Cases)           │
│  - FlightDataService                            │
│  - FlightDataProcessingService                  │
│  - Orchestration Logic                          │
└───────────────────┬─────────────────────────────┘
                    │
┌───────────────────▼─────────────────────────────┐
│         DOMAIN LAYER (Core Business Logic)      │
│  ┌──────────────────────────────────────┐       │
│  │  Entities:                           │       │
│  │  - FlightState (icao24, position,    │       │
│  │    velocity, country, etc.)          │       │
│  └──────────────────────────────────────┘       │
│  ┌──────────────────────────────────────┐       │
│  │  Ports (Interfaces):                 │       │
│  │  - FlightDataProvider                │       │
│  │  - FlightDataPublisher               │       │
│  │  - FlightDataConsumer                │       │
│  │  - FlightDataRepository              │       │
│  └──────────────────────────────────────┘       │
└───────────────────┬─────────────────────────────┘
                    │
┌───────────────────▼─────────────────────────────┐
│    INFRASTRUCTURE LAYER (Secondary Adapters)    │
│  - OpenSkyApiAdapter (HTTP client)              │
│  - KafkaProducerAdapter (KafkaJS)               │
│  - KafkaConsumerAdapter (KafkaJS)               │
│  - ConsoleRepositoryAdapter (stdout)            │
│  - Config files (kafka.js, api.js)              │
└─────────────────────────────────────────────────┘
```

### Componentes por Capa

#### 1. Domain Layer (Núcleo del Hexágono)

**Ubicación**: `src/domain/`

**Entities**: Modelos de datos puros sin dependencias externas
- [opensky-producer/src/domain/entities/FlightState.js](opensky-producer/src/domain/entities/FlightState.js)
- [opensky-consumer/src/domain/entities/FlightState.js](opensky-consumer/src/domain/entities/FlightState.js)

```javascript
export class FlightState {
  constructor({
    icao24, callsign, origin_country, time_position,
    last_contact, longitude, latitude, baro_altitude,
    on_ground, velocity, true_track, vertical_rate,
    sensors, geo_altitude, squawk, spi, position_source
  }) {
    this.icao24 = icao24;
    this.callsign = callsign?.trim();
    this.originCountry = origin_country;
    // ... sin lógica de infraestructura
  }
}
```

**Ports (Interfaces)**: Contratos que deben cumplir los adaptadores

Producer Ports:
- [FlightDataProvider](opensky-producer/src/domain/ports/FlightDataProvider.js): Obtiene datos de vuelos
- [FlightDataPublisher](opensky-producer/src/domain/ports/FlightDataPublisher.js): Publica eventos
- [FlightDataProducer](opensky-producer/src/domain/ports/FlightDataProducer.js): Produce mensajes Kafka

Consumer Ports:
- [FlightDataConsumer](opensky-consumer/src/domain/ports/FlightDataConsumer.js): Consume mensajes Kafka
- [FlightDataRepository](opensky-consumer/src/domain/ports/FlightDataRepository.js): Persiste datos

#### 2. Application Layer (Casos de Uso)

**Ubicación**: `src/application/services/`

Orquesta la lógica de negocio usando puertos del dominio:

- [FlightDataService](opensky-producer/src/application/services/FlightDataService.js): Coordina obtención y publicación
- [FlightDataProcessingService](opensky-consumer/src/application/services/FlightDataProcessingService.js): Procesa mensajes en batches

```javascript
export class FlightDataService {
  constructor(flightDataProvider, flightDataPublisher, logger) {
    this.provider = flightDataProvider;  // Port
    this.publisher = flightDataPublisher; // Port
    this.logger = logger;
  }

  async processAndPublishFlightData() {
    // Lógica de negocio sin conocer implementación de infraestructura
    const states = await this.provider.getAllFlightStates();
    const validStates = states.filter(s => s.isValid());
    await this.publisher.publishFlightStates(validStates);
  }
}
```

#### 3. Infrastructure Layer (Adaptadores)

**Ubicación**: `src/infrastructure/adapters/`

Implementaciones concretas de los puertos:

**Producer Adapters:**
- [OpenSkyApiAdapter](opensky-producer/src/infrastructure/adapters/OpenSkyApiAdapter.js): Implementa `FlightDataProvider`
  - Consume API REST de OpenSky
  - Maneja rate limiting y backoff
  - Transforma JSON a entidades `FlightState`

- [KafkaProducerAdapter](opensky-producer/src/infrastructure/adapters/KafkaProducerAdapter.js): Implementa `FlightDataPublisher`
  - Produce mensajes a Kafka usando KafkaJS
  - Serializa entidades a JSON
  - Aplica compresión GZIP

**Consumer Adapters:**
- [KafkaConsumerAdapter](opensky-consumer/src/infrastructure/adapters/KafkaConsumerAdapter.js): Implementa `FlightDataConsumer`
  - Consume mensajes de Kafka
  - Deserializa JSON a entidades
  - Maneja offsets y rebalanceo

- [ConsoleRepositoryAdapter](opensky-consumer/src/infrastructure/adapters/ConsoleRepositoryAdapter.js): Implementa `FlightDataRepository`
  - Persiste en stdout (fácilmente reemplazable por DB adapter)

#### 4. Interfaces Layer (Puntos de Entrada)

**Ubicación**: `src/interfaces/`

Adaptadores primarios que inician casos de uso:

- [ConsoleInterface](opensky-producer/src/interfaces/cli/ConsoleInterface.js): CLI para comandos manuales
- [HealthServer](opensky-producer/src/interfaces/http/HealthServer.js): Endpoints HTTP para health checks
- Cron Scheduler: Trigger periódico en [index.js](opensky-producer/index.js#L143-L349)

### Beneficios de esta Arquitectura

1. **Testabilidad**: Dominio y aplicación se pueden testear sin infraestructura real (mocks de puertos)
2. **Independencia de Framework**: Cambiar de KafkaJS a otra librería solo requiere crear nuevo adapter
3. **Reemplazo de Componentes**: Cambiar de console output a PostgreSQL solo requiere implementar nuevo `Repository` adapter
4. **Lógica de Negocio Protegida**: El núcleo (dominio) no se contamina con detalles técnicos
5. **Evolución Independiente**: Capas externas pueden cambiar sin afectar el núcleo

---

## 📈 Auto-escalamiento con KEDA

### ¿Qué es KEDA?

**KEDA** (Kubernetes Event Driven Autoscaling) es un componente de Kubernetes que extiende el Horizontal Pod Autoscaler (HPA) para permitir auto-escalamiento basado en eventos externos, no solo en métricas de recursos (CPU/Memoria).

### Arquitectura de KEDA en el Proyecto

```mermaid
graph TB
    subgraph "KEDA Components"
        KEDA_OP[KEDA Operator]
        KEDA_MS[Metrics Server]
        SO_PROD[ScaledObject: Producer<br/>Trigger: CPU]
        SO_CONS[ScaledObject: Consumer<br/>Trigger: Kafka Lag]
    end

    subgraph "Kubernetes"
        HPA_PROD[HPA - Producer]
        HPA_CONS[HPA - Consumer]
        DEPLOY_PROD[Deployment: opensky-producer]
        DEPLOY_CONS[Deployment: opensky-consumer]
    end

    subgraph "External Metrics Source"
        KAFKA[Kafka Cluster<br/>Consumer Group Lag]
        METRICS_SRV[Kubernetes Metrics Server<br/>CPU/Memory]
    end

    SO_PROD -->|Creates/Updates| HPA_PROD
    SO_CONS -->|Creates/Updates| HPA_CONS

    KEDA_MS -->|Query Lag| KAFKA
    KEDA_MS -->|Query CPU| METRICS_SRV

    HPA_PROD -->|Scale| DEPLOY_PROD
    HPA_CONS -->|Scale| DEPLOY_CONS

    KEDA_OP -->|Manages| SO_PROD
    KEDA_OP -->|Manages| SO_CONS
    KEDA_OP -->|Exposes Metrics| KEDA_MS

    style SO_PROD fill:#ffe6f0
    style SO_CONS fill:#ffe6f0
    style KAFKA fill:#fff4e6
```

### Configuración de Scalers

#### Producer Scaler (CPU-based)

**Archivo**: [kubernetes/keda-opensky-producer-scaler.yaml](kubernetes/keda-opensky-producer-scaler.yaml)

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: opensky-producer-scaler
  namespace: opensky
spec:
  scaleTargetRef:
    name: opensky-producer
  pollingInterval: 30          # Verificar cada 30 segundos
  cooldownPeriod: 300          # Esperar 5 min antes de scale-down
  minReplicaCount: 1           # Mínimo 1 pod siempre activo
  maxReplicaCount: 3           # Máximo 3 pods
  triggers:
    - type: cpu
      metadata:
        value: "70"            # Escalar si CPU > 70%
```

**Lógica de Escalamiento:**
- **Scale Up**: Cuando CPU promedio > 70%, agregar replicas
- **Scale Down**: Después de 5 minutos con CPU < 70%, reducir replicas
- **Límites**: Nunca menos de 1 pod, nunca más de 3 pods

#### Consumer Scaler (Kafka Lag-based)

**Archivo**: [kubernetes/keda-opensky-consumer-scaler.yaml](kubernetes/keda-opensky-consumer-scaler.yaml)

```yaml
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: opensky-consumer-scaler
  namespace: opensky
spec:
  scaleTargetRef:
    name: opensky-consumer
  pollingInterval: 15          # Verificar cada 15 segundos (más agresivo)
  cooldownPeriod: 60           # Esperar 1 min antes de scale-down
  minReplicaCount: 1
  maxReplicaCount: 10          # Hasta 10 pods para picos de carga
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: opensky-cluster-kafka-bootstrap.opensky.svc:9092
        consumerGroup: opensky-consumers
        topic: flight-states
        lagThreshold: "100"    # Escalar si hay > 100 mensajes sin procesar
        offsetResetPolicy: latest
```

**Lógica de Escalamiento:**
- **Scale Up**: Si el lag del consumer group > 100 mensajes, agregar pods
- **Scale Down**: Después de 1 minuto con lag < 100, reducir pods
- **Límites**: 1-10 pods (12 particiones permiten hasta 12 consumidores)

### Fórmula de Cálculo de Replicas

KEDA usa la siguiente fórmula para calcular replicas necesarias:

```
desiredReplicas = ceil(currentMetricValue / targetMetricValue)
```

**Ejemplo para Consumer:**
- Lag actual: 850 mensajes
- Threshold: 100 mensajes
- Replicas deseadas: `ceil(850 / 100) = 9 pods`

### Monitorear Auto-escalamiento

```bash
# Ver estado de ScaledObjects
kubectl get scaledobjects -n opensky

# Describir scaler de consumer
kubectl describe scaledobject opensky-consumer-scaler -n opensky

# Ver HPA generada automáticamente
kubectl get hpa -n opensky

# Monitorear replicas en tiempo real
watch kubectl get pods -n opensky -l app=opensky-consumer

# Ver eventos de escalamiento
kubectl get events -n opensky --sort-by='.lastTimestamp' | grep -i scaled

# Ver métricas de lag expuestas por KEDA
kubectl get --raw "/apis/external.metrics.k8s.io/v1beta1/namespaces/opensky/kafka-opensky-consumers-flight-states" | jq
```

### Escenarios de Escalamiento

#### Escenario 1: Tráfico Normal
- **Producer**: 1 pod (suficiente para 60s/request)
- **Consumer**: 1-2 pods (procesa en tiempo real)
- **Lag**: < 100 mensajes

#### Escenario 2: Pico de Tráfico
- **Producer**: 2-3 pods (múltiples regions de OpenSky o menor intervalo)
- **Consumer**: 5-8 pods (lag acumulado > 500 mensajes)
- **Lag**: 500-800 mensajes
- **Tiempo de escalamiento**: ~30-60 segundos

#### Escenario 3: Recuperación de Downtime
- **Scenario**: Kafka o consumers estuvieron down 30 minutos
- **Lag acumulado**: ~30,000 mensajes (500 msgs/min)
- **Consumer**: Scale-up a 10 pods (máximo)
- **Tiempo de recuperación**: ~3-5 minutos para procesar backlog

---

## 📊 Observabilidad y Monitoreo

### Stack de Observabilidad

```
┌─────────────────────────────────────────────────────┐
│                  OBSERVABILITY STACK                 │
│                                                      │
│  ┌────────────┐      ┌────────────┐                 │
│  │ Prometheus │─────▶│  Grafana   │                 │
│  │  (Metrics) │      │(Dashboards)│                 │
│  └─────┬──────┘      └────────────┘                 │
│        │                                             │
│        │ scrape /metrics every 15s                   │
│        │                                             │
│  ┌─────▼──────┐      ┌────────────┐                 │
│  │  Producer  │      │  Consumer  │                 │
│  │  Pods      │      │  Pods      │                 │
│  │  :8080     │      │  :8080     │                 │
│  └────────────┘      └────────────┘                 │
│                                                      │
│  ┌─────────────────────────────┐                    │
│  │   Kafka Cluster (JMX)       │                    │
│  │   - Broker metrics          │                    │
│  │   - Topic metrics           │                    │
│  │   - Consumer group metrics  │                    │
│  └─────────────────────────────┘                    │
│                                                      │
│  ┌─────────────────────────────┐                    │
│  │   AlertManager              │                    │
│  │   - PrometheusRule alerts   │                    │
│  │   - Notification channels   │                    │
│  └─────────────────────────────┘                    │
└─────────────────────────────────────────────────────┘
```

### Métricas Disponibles

#### Métricas de Aplicación (Producer/Consumer)

Los servicios exponen métricas básicas en formato Prometheus:

**Endpoint**: `http://<pod-ip>:8080/metrics`

```prometheus
# HELP process_uptime_seconds The uptime of the Node.js process in seconds
# TYPE process_uptime_seconds counter
process_uptime_seconds 3650

# Métricas adicionales disponibles vía Winston & KafkaJS:
# - kafka_producer_request_total
# - kafka_producer_request_duration_seconds
# - kafka_consumer_lag
# - kafka_consumer_messages_consumed_total
```

#### Métricas de Kafka (JMX Exporter)

Strimzi expone automáticamente métricas JMX de Kafka:

```prometheus
# Broker metrics
kafka_server_brokertopicmetrics_messagesinpersec
kafka_server_brokertopicmetrics_bytesinpersec
kafka_controller_kafkacontroller_activecontrollercount

# Topic metrics
kafka_server_brokertopicmetrics_messagesinpersec{topic="flight-states"}

# Consumer group metrics
kafka_consumer_coordinator_commit_latency_avg
kafka_consumer_fetch_manager_records_lag_max{topic="flight-states"}
```

### Configuración de Prometheus

#### ServiceMonitor para Producer

**Archivo**: [kubernetes/opensky-producer-monitor.yaml](kubernetes/opensky-producer-monitor.yaml)

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: opensky-producer-monitor
  namespace: opensky
spec:
  selector:
    matchLabels:
      app: opensky-producer
  endpoints:
    - port: http
      interval: 15s
      path: /metrics
```

### Reglas de Alertas

**Archivo**: [kubernetes/opensky-keda-alerts.yaml](kubernetes/opensky-keda-alerts.yaml)

#### Alerta 1: Consumer Lag Alto

```yaml
- alert: KedaConsumerLagHigh
  expr: |
    kafka_consumer_fetch_manager_records_lag_max{topic="flight-states"} > 1000
  for: 5m
  labels:
    severity: warning
    component: consumer
  annotations:
    summary: "Alto lag en consumidores de Kafka"
    description: "El lag del consumer group opensky-consumers es > 1000 mensajes por más de 5 minutos. Valor actual: {{ $value }}"
```

#### Alerta 2: Consumer Lag Crítico

```yaml
- alert: KedaConsumerLagCritical
  expr: |
    kafka_consumer_fetch_manager_records_lag_max{topic="flight-states"} > 5000
  for: 10m
  labels:
    severity: critical
    component: consumer
  annotations:
    summary: "Lag crítico en consumidores"
    description: "El lag supera los 5000 mensajes. Se requiere intervención. Lag actual: {{ $value }}"
```

#### Alerta 3: Rate Limit Errors

```yaml
- alert: OpenSkyRateLimitErrors
  expr: |
    rate(opensky_api_errors_total{error_type="rate_limit"}[15m]) > 50
  for: 15m
  labels:
    severity: warning
    component: producer
  annotations:
    summary: "Múltiples errores de rate limit en OpenSky API"
    description: "Se detectaron > 50 errores 429 en los últimos 15 minutos"
```

### Dashboards de Grafana

#### Dashboard 1: OpenSky Pipeline Overview

**Archivo**: [kubernetes/opensky-grafana-dashboard.yaml](kubernetes/opensky-grafana-dashboard.yaml)

**Paneles incluidos:**

1. **Producer Metrics**
   - Requests per minute a OpenSky API
   - Error rate (429, timeouts, etc.)
   - Messages published to Kafka
   - Average publish latency

2. **Kafka Metrics**
   - Messages in/out per second
   - Partition distribution
   - Replication lag
   - Broker disk usage

3. **Consumer Metrics**
   - Consumer lag por partición
   - Messages consumed per second
   - Processing latency (end-to-end)
   - Error rate

4. **KEDA Autoscaling**
   - Current replicas (producer/consumer)
   - Scale up/down events
   - Target vs current metric value

5. **Resource Usage**
   - CPU usage per pod
   - Memory usage per pod
   - Network I/O

#### Dashboard 2: Kafka Cluster Health

**Archivo**: [kubernetes/opensky-kafka-dashboard.json](kubernetes/opensky-kafka-dashboard.json)

**Paneles incluidos:**
- Broker availability
- Under-replicated partitions
- ISR (In-Sync Replicas) count
- Topic size growth
- Consumer group lag per partition

### Acceso a Grafana

```bash
# Port-forward a Grafana
kubectl port-forward -n monitoring svc/grafana 3000:3000

# Acceder en navegador
# URL: http://localhost:3000
# Default credentials (si es instalación fresca):
# Username: admin
# Password: admin (cambiar en primer login)

# Importar dashboards desde ConfigMaps
# 1. Ir a Dashboards > Import
# 2. Subir archivo kubernetes/opensky-kafka-dashboard.json
```

### Logs Estructurados

Ambos servicios usan **Winston** para logging estructurado en formato JSON:

```json
{
  "level": "info",
  "message": "Tarea completada. Procesados 1247 estados de vuelo",
  "service": "opensky-producer",
  "timestamp": "2025-10-30T15:23:45.123Z"
}
```

**Ver logs en Kubernetes:**
```bash
# Logs de producer
kubectl logs -n opensky -l app=opensky-producer -f --tail=100

# Logs de consumer con filtro JSON
kubectl logs -n opensky -l app=opensky-consumer -f --tail=100 | jq .

# Logs de Kafka (troubleshooting)
kubectl logs -n opensky opensky-cluster-kafka-0 -f
```

---

## 🧪 Pruebas y Validación

### Pruebas Unitarias

El proyecto usa **Jest** como framework de testing. Aunque los tests no están implementados, la estructura hexagonal facilita su creación.

#### Estructura de Tests Sugerida

```
opensky-producer/
├── src/
│   └── __tests__/
│       ├── domain/
│       │   └── entities/
│       │       └── FlightState.test.js
│       ├── application/
│       │   └── services/
│       │       └── FlightDataService.test.js
│       └── infrastructure/
│           └── adapters/
│               ├── OpenSkyApiAdapter.test.js
│               └── KafkaProducerAdapter.test.js
```

#### Ejemplo de Test Unitario (Domain Entity)

```javascript
// FlightState.test.js
import { FlightState } from '../../../domain/entities/FlightState';

describe('FlightState', () => {
  test('should create valid flight state', () => {
    const state = new FlightState({
      icao24: 'abc123',
      callsign: 'DLH123',
      origin_country: 'Germany',
      longitude: 13.4050,
      latitude: 52.5200,
      baro_altitude: 10000,
      velocity: 250
    });

    expect(state.icao24).toBe('abc123');
    expect(state.callsign).toBe('DLH123');
    expect(state.isValid()).toBe(true);
  });

  test('should invalidate flight without position', () => {
    const state = new FlightState({
      icao24: 'abc123',
      longitude: null,
      latitude: null
    });

    expect(state.isValid()).toBe(false);
  });
});
```

#### Ejemplo de Test de Servicio (con Mocks)

```javascript
// FlightDataService.test.js
import { FlightDataService } from '../../../application/services/FlightDataService';

describe('FlightDataService', () => {
  let service;
  let mockProvider;
  let mockPublisher;
  let mockLogger;

  beforeEach(() => {
    // Mocks de los puertos (sin dependencias reales)
    mockProvider = {
      getAllFlightStates: jest.fn()
    };
    mockPublisher = {
      connect: jest.fn(),
      publishFlightStates: jest.fn()
    };
    mockLogger = {
      info: jest.fn(),
      error: jest.fn()
    };

    service = new FlightDataService(mockProvider, mockPublisher, mockLogger);
  });

  test('should process and publish valid flight states', async () => {
    const mockStates = [
      { icao24: 'a1', isValid: () => true },
      { icao24: 'a2', isValid: () => false },
      { icao24: 'a3', isValid: () => true }
    ];

    mockProvider.getAllFlightStates.mockResolvedValue(mockStates);

    const count = await service.processAndPublishFlightData();

    expect(mockProvider.getAllFlightStates).toHaveBeenCalledTimes(1);
    expect(mockPublisher.publishFlightStates).toHaveBeenCalledWith(
      expect.arrayContaining([
        expect.objectContaining({ icao24: 'a1' }),
        expect.objectContaining({ icao24: 'a3' })
      ])
    );
    expect(count).toBe(2); // Solo estados válidos
  });
});
```

#### Ejecutar Tests

```bash
# En directorio de producer o consumer
cd opensky-producer

# Instalar dependencias de desarrollo
npm install

# Ejecutar todos los tests
npm test

# Ejecutar con cobertura
npm test -- --coverage

# Modo watch (durante desarrollo)
npm test -- --watch

# Tests específicos
npm test -- FlightState.test.js
```

### Pruebas de Integración

#### Test 1: Flujo End-to-End Completo

```bash
#!/bin/bash
# integration-test.sh

echo "=== Test de Integración OpenSky Pipeline ==="

# 1. Verificar producer está corriendo
echo "1. Verificando producer..."
kubectl get pods -n opensky -l app=opensky-producer | grep Running
if [ $? -ne 0 ]; then
  echo "ERROR: Producer no está corriendo"
  exit 1
fi

# 2. Verificar consumer está corriendo
echo "2. Verificando consumer..."
kubectl get pods -n opensky -l app=opensky-consumer | grep Running
if [ $? -ne 0 ]; then
  echo "ERROR: Consumer no está corriendo"
  exit 1
fi

# 3. Verificar health check de producer
echo "3. Probando health check..."
PRODUCER_POD=$(kubectl get pods -n opensky -l app=opensky-producer -o jsonpath='{.items[0].metadata.name}')
kubectl exec -n opensky $PRODUCER_POD -- wget -qO- http://localhost:8080/health
if [ $? -ne 0 ]; then
  echo "ERROR: Health check falló"
  exit 1
fi

# 4. Verificar que hay mensajes en Kafka
echo "4. Verificando mensajes en Kafka..."
MSG_COUNT=$(kubectl exec -n opensky opensky-cluster-kafka-0 -- \
  bin/kafka-run-class.sh kafka.tools.GetOffsetShell \
  --broker-list localhost:9092 \
  --topic flight-states \
  --time -1 | awk -F: '{sum += $3} END {print sum}')

echo "Mensajes totales en topic: $MSG_COUNT"
if [ "$MSG_COUNT" -lt 1 ]; then
  echo "ERROR: No hay mensajes en Kafka"
  exit 1
fi

# 5. Verificar consumer lag
echo "5. Verificando consumer lag..."
kubectl exec -n opensky opensky-cluster-kafka-0 -- \
  bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group opensky-consumers \
  --describe

echo "=== Test completado exitosamente ==="
```

#### Test 2: Auto-escalamiento de Consumers

```bash
#!/bin/bash
# test-autoscaling.sh

echo "=== Test de Auto-escalamiento KEDA ==="

# 1. Verificar replicas iniciales
echo "1. Replicas iniciales:"
kubectl get deployment opensky-consumer -n opensky -o jsonpath='{.status.replicas}'
echo ""

# 2. Generar carga (escalar producer temporalmente)
echo "2. Generando carga (escalando producer a 3 replicas)..."
kubectl scale deployment opensky-producer -n opensky --replicas=3

# 3. Esperar y monitorear lag
echo "3. Monitoreando lag cada 10 segundos..."
for i in {1..20}; do
  echo "--- Iteración $i ---"
  kubectl exec -n opensky opensky-cluster-kafka-0 -- \
    bin/kafka-consumer-groups.sh \
    --bootstrap-server localhost:9092 \
    --group opensky-consumers \
    --describe | grep flight-states

  REPLICAS=$(kubectl get deployment opensky-consumer -n opensky -o jsonpath='{.status.replicas}')
  echo "Replicas actuales de consumer: $REPLICAS"

  sleep 10
done

# 4. Restaurar producer a 1 replica
echo "4. Restaurando producer a 1 replica..."
kubectl scale deployment opensky-producer -n opensky --replicas=1

echo "=== Test completado ==="
```

### Pruebas de Carga

#### Simular Alta Carga con K6

```javascript
// load-test.js
import http from 'k6/http';
import { check, sleep } from 'k6';

export let options = {
  stages: [
    { duration: '2m', target: 10 },  // Ramp up to 10 users
    { duration: '5m', target: 10 },  // Stay at 10 users
    { duration: '2m', target: 0 },   // Ramp down
  ],
  thresholds: {
    http_req_duration: ['p(95)<500'], // 95% requests < 500ms
  },
};

export default function () {
  let response = http.get('http://opensky-producer-service.opensky.svc:8080/health');

  check(response, {
    'status is 200': (r) => r.status === 200,
    'response time < 500ms': (r) => r.timings.duration < 500,
  });

  sleep(1);
}
```

**Ejecutar test:**
```bash
k6 run load-test.js
```

### Validación de Despliegue

**Checklist Post-Despliegue:**

- [ ] Namespace `opensky` creado
- [ ] ConfigMap y Secret aplicados correctamente
- [ ] Strimzi Operator corriendo
- [ ] Kafka cluster con 3 brokers en estado `READY`
- [ ] Zookeeper cluster con 3 nodos activos
- [ ] Topic `flight-states` creado con 12 particiones
- [ ] Producer deployment con al menos 1 pod `Running`
- [ ] Consumer deployment con al menos 1 pod `Running`
- [ ] Health checks pasando en ambos servicios
- [ ] KEDA ScaledObjects creados correctamente
- [ ] HPAs generadas por KEDA visibles
- [ ] Mensajes fluyendo en Kafka (verificar con console consumer)
- [ ] Consumer procesando mensajes (verificar logs)
- [ ] Prometheus scraping métricas (verificar targets)
- [ ] Grafana dashboards cargados
- [ ] Alertas configuradas en Prometheus

**Script de validación:**
```bash
# Ejecutar todas las validaciones
kubectl get all,scaledobjects,kafkas,kafkatopics -n opensky
kubectl logs -n opensky -l app=opensky-producer --tail=20
kubectl logs -n opensky -l app=opensky-consumer --tail=20
```

---

## 🛠️ Troubleshooting

### Problemas Comunes y Soluciones

#### 1. Producer no recibe datos de OpenSky API

**Síntomas:**
```
Error: Request failed with status code 429
Error: connect ETIMEDOUT
```

**Causas posibles:**
- Rate limiting de OpenSky API (429)
- Timeout de red
- API de OpenSky temporalmente no disponible

**Soluciones:**
```bash
# Verificar logs del producer
kubectl logs -n opensky -l app=opensky-producer --tail=50

# Verificar variable OPENSKY_REQUEST_INTERVAL (debe ser >= 10000ms)
kubectl get configmap opensky-config -n opensky -o yaml | grep INTERVAL

# Aumentar intervalo si es necesario
kubectl edit configmap opensky-config -n opensky
# Cambiar OPENSKY_REQUEST_INTERVAL a 60000 o más
# Luego reiniciar producer
kubectl rollout restart deployment opensky-producer -n opensky

# Verificar conectividad desde el pod
PRODUCER_POD=$(kubectl get pods -n opensky -l app=opensky-producer -o jsonpath='{.items[0].metadata.name}')
kubectl exec -n opensky $PRODUCER_POD -- wget -O- --timeout=10 https://opensky-network.org/api/states/all
```

#### 2. Consumer no procesa mensajes (lag alto)

**Síntomas:**
```
Consumer lag: 5000+ messages
No output in consumer logs
```

**Causas posibles:**
- Consumer group rebalancing
- Errores en deserialización
- Procesamiento muy lento
- Consumer crashed

**Soluciones:**
```bash
# Verificar estado de consumers
kubectl get pods -n opensky -l app=opensky-consumer

# Ver logs de consumer (buscar errores)
kubectl logs -n opensky -l app=opensky-consumer --tail=100

# Verificar lag detallado por partición
kubectl exec -n opensky opensky-cluster-kafka-0 -- \
  bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group opensky-consumers \
  --describe

# Verificar si KEDA está escalando
kubectl get scaledobject opensky-consumer-scaler -n opensky -o yaml

# Forzar scale-up manual temporalmente
kubectl scale deployment opensky-consumer -n opensky --replicas=5

# Resetear offsets si es necesario (¡CUIDADO! Reprocesará mensajes)
kubectl exec -n opensky opensky-cluster-kafka-0 -- \
  bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --group opensky-consumers \
  --reset-offsets --to-latest --topic flight-states --execute
```

#### 3. Kafka Cluster no está READY

**Síntomas:**
```
opensky-cluster   False
Pods en estado Pending o CrashLoopBackOff
```

**Causas posibles:**
- Recursos insuficientes en el cluster
- PersistentVolumes no disponibles
- Configuración incorrecta de Strimzi

**Soluciones:**
```bash
# Ver estado del cluster Kafka
kubectl get kafka opensky-cluster -n opensky -o yaml

# Ver eventos del cluster
kubectl describe kafka opensky-cluster -n opensky

# Ver logs del operador Strimzi
kubectl logs -n opensky -l name=strimzi-cluster-operator --tail=100

# Verificar PVCs
kubectl get pvc -n opensky

# Si hay problemas de storage, verificar StorageClass
kubectl get storageclass

# Verificar recursos del nodo
kubectl top nodes

# Si es problema de recursos, reducir réplicas temporalmente
kubectl edit kafka opensky-cluster -n opensky
# Cambiar replicas de Kafka de 3 a 1
# Cambiar replicas de Zookeeper de 3 a 1
```

#### 4. KEDA no escala pods

**Síntomas:**
```
Lag alto pero consumer no escala
ScaledObject en estado "Unknown"
```

**Causas posibles:**
- KEDA no instalado correctamente
- Métricas no disponibles
- Configuración incorrecta del trigger

**Soluciones:**
```bash
# Verificar KEDA está instalado
kubectl get pods -n keda

# Ver estado del ScaledObject
kubectl get scaledobject -n opensky
kubectl describe scaledobject opensky-consumer-scaler -n opensky

# Ver HPA generada por KEDA
kubectl get hpa -n opensky

# Ver logs de KEDA operator
kubectl logs -n keda -l app=keda-operator --tail=50

# Probar trigger manualmente
kubectl get --raw "/apis/external.metrics.k8s.io/v1beta1/namespaces/opensky/kafka-opensky-consumers-flight-states"

# Recrear ScaledObject si es necesario
kubectl delete scaledobject opensky-consumer-scaler -n opensky
kubectl apply -f kubernetes/keda-opensky-consumer-scaler.yaml
```

#### 5. Health Checks fallando

**Síntomas:**
```
Readiness probe failed: Get http://...:8080/health: dial tcp ...: connect: connection refused
Pods restarting continuamente
```

**Causas posibles:**
- Aplicación no inició correctamente
- Puerto 8080 no está escuchando
- Timeout muy corto

**Soluciones:**
```bash
# Ver logs de inicio del pod
kubectl logs -n opensky <pod-name> --previous

# Verificar puerto está escuchando
kubectl exec -n opensky <pod-name> -- netstat -tuln | grep 8080

# Probar health check manualmente
kubectl exec -n opensky <pod-name> -- wget -qO- http://localhost:8080/health

# Aumentar initialDelaySeconds si la app tarda en iniciar
kubectl edit deployment opensky-producer -n opensky
# Cambiar readinessProbe.initialDelaySeconds de 15 a 30
```

#### 6. Prometheus no scraping métricas

**Síntomas:**
```
No data en Grafana dashboards
Targets "down" en Prometheus
```

**Causas posibles:**
- ServiceMonitor no creado o mal configurado
- Prometheus no tiene permisos RBAC
- Network policies bloqueando tráfico

**Soluciones:**
```bash
# Verificar ServiceMonitor
kubectl get servicemonitor -n opensky

# Ver configuración de Prometheus (si usas Prometheus Operator)
kubectl get prometheus -n monitoring -o yaml

# Ver targets en Prometheus UI
kubectl port-forward -n monitoring svc/prometheus 9090:9090
# Abrir http://localhost:9090/targets

# Verificar connectivity desde Prometheus
PROM_POD=$(kubectl get pods -n monitoring -l app=prometheus -o jsonpath='{.items[0].metadata.name}')
kubectl exec -n monitoring $PROM_POD -- wget -qO- http://opensky-producer-service.opensky.svc:8080/metrics
```

### Logs y Debugging

#### Habilitar Debug Logging

```bash
# Cambiar nivel de logging a debug
kubectl set env deployment/opensky-producer -n opensky LOG_LEVEL=debug
kubectl set env deployment/opensky-consumer -n opensky LOG_LEVEL=debug

# Verificar cambio
kubectl logs -n opensky -l app=opensky-producer --tail=20
```

#### Ver Logs Estructurados con jq

```bash
# Logs del producer en formato JSON pretty-printed
kubectl logs -n opensky -l app=opensky-producer -f | jq .

# Filtrar solo errores
kubectl logs -n opensky -l app=opensky-consumer -f | jq 'select(.level == "error")'

# Filtrar por mensaje específico
kubectl logs -n opensky -l app=opensky-producer -f | jq 'select(.message | contains("429"))'
```

#### Debugging de Red

```bash
# Exec en pod para debugging
kubectl exec -n opensky <pod-name> -it -- /bin/sh

# Dentro del pod:
wget -qO- http://opensky-cluster-kafka-bootstrap.opensky.svc:9092
nslookup opensky-cluster-kafka-bootstrap.opensky.svc
ping opensky-cluster-kafka-0.opensky-cluster-kafka-brokers.opensky.svc

# Verificar DNS
nslookup flight-states
```

---

## ✅ Mejores Prácticas

### Desarrollo

1. **Seguir Arquitectura Hexagonal**
   - Mantener dominio libre de dependencias externas
   - Definir puertos (interfaces) antes de adaptadores
   - Usar inyección de dependencias

2. **Gestión de Configuración**
   - Usar variables de entorno para configuración
   - Nunca hardcodear valores en código
   - Separar config por entorno (dev/staging/prod)

3. **Logging**
   - Usar logging estructurado (JSON)
   - Incluir context (trace IDs, request IDs)
   - Niveles apropiados (debug/info/warn/error)

4. **Testing**
   - Tests unitarios para dominio y aplicación
   - Mocks para puertos en tests
   - Tests de integración para adaptadores

### Despliegue

1. **Resource Limits**
   - Siempre definir requests y limits
   - Monitorear uso real y ajustar
   - Prevenir OOMKilled con límites apropiados

2. **Health Checks**
   - Implementar readiness y liveness probes
   - Readiness: ¿Puede recibir tráfico?
   - Liveness: ¿Está vivo o necesita restart?

3. **Graceful Shutdown**
   - Manejar señales SIGTERM/SIGINT
   - Cerrar conexiones limpiamente
   - Flush buffers antes de salir

4. **Secrets Management**
   - Usar Kubernetes Secrets para datos sensibles
   - Encriptar secrets at-rest
   - Rotar credenciales regularmente

### Kafka

1. **Producer Configuration**
   - Idempotencia habilitada (`idempotent: true`)
   - Compression (GZIP para balance size/CPU)
   - Retry apropiado con backoff

2. **Consumer Configuration**
   - Manual commit para control preciso
   - Batch processing para eficiencia
   - Manejo de rebalanceo

3. **Topic Design**
   - Particiones suficientes para paralelización
   - Replication factor >= 3 para HA
   - Retención basada en SLA y storage

### Observabilidad

1. **Métricas**
   - Exponer métricas en formato Prometheus
   - Incluir métricas de negocio (no solo técnicas)
   - Dashboards para diferentes audiencias

2. **Alertas**
   - Alert on symptoms, not causes
   - Definir SLIs/SLOs claros
   - Reducir alert fatigue (evitar falsos positivos)

3. **Tracing** (Futuro)
   - Implementar distributed tracing (OpenTelemetry)
   - Trace requests end-to-end
   - Incluir trace IDs en logs

### Seguridad

1. **Least Privilege**
   - Usar ServiceAccounts específicos
   - RBAC mínimo necesario
   - Network Policies para segmentar tráfico

2. **Image Security**
   - Usar imágenes base oficiales
   - Scan vulnerabilities regularmente
   - Usuario no-root en containers

3. **Secrets**
   - Nunca commitear secrets en git
   - Usar sealed secrets o external secrets
   - Encriptar en tránsito (TLS)

---

## 🚀 Roadmap y Extensibilidad

### Features Planeados

#### Fase 1: Persistencia Real

**Objetivo**: Reemplazar ConsoleRepositoryAdapter con persistencia real

**Opciones:**
- **PostgreSQL**: Base de datos relacional con TimescaleDB para series temporales
- **MongoDB**: Base de datos documental para almacenar JSON directamente
- **InfluxDB**: Base de datos de series temporales optimizada
- **Elasticsearch**: Para búsqueda y análisis en tiempo real

**Implementación:**
```javascript
// Nueva implementación de puerto
export class PostgresRepositoryAdapter {
  async save(flightStates) {
    // INSERT INTO flight_states (icao24, lat, lon, timestamp, ...)
  }

  async findByIcao24(icao24) {
    // SELECT * FROM flight_states WHERE icao24 = ?
  }
}
```

#### Fase 2: API REST para Consultas

**Objetivo**: Exponer API REST para consultar datos de vuelos

**Stack sugerido:**
- Express.js o Fastify
- OpenAPI/Swagger documentation
- Rate limiting con Redis
- JWT authentication

**Endpoints:**
```
GET /api/v1/flights               # Listar vuelos activos
GET /api/v1/flights/:icao24       # Detalle de vuelo específico
GET /api/v1/flights/country/:iso  # Vuelos por país
GET /api/v1/statistics            # Estadísticas agregadas
```

#### Fase 3: Enrichment y ML

**Objetivo**: Enriquecer datos con información adicional y predicciones

**Features:**
- Geocoding reverse (coordenadas → ciudad)
- Predicción de rutas usando ML
- Detección de anomalías en trayectorias
- Clasificación de tipos de vuelo

**Stack:**
- Python microservice para ML (TensorFlow/PyTorch)
- Kafka Streams para enrichment en tiempo real
- Redis para caché de lookups

#### Fase 4: Frontend en Tiempo Real

**Objetivo**: Dashboard web interactivo con mapa de vuelos

**Stack:**
- React.js o Vue.js
- WebSockets (Socket.io) para updates en tiempo real
- Leaflet.js o Mapbox para mapas
- Chart.js para gráficos

**Features:**
- Mapa mundial con posiciones actuales
- Filtros por país, aerolínea, altitud
- Timeline histórico
- Alertas personalizadas

#### Fase 5: CI/CD Pipeline

**Objetivo**: Automatizar build, test y deploy

**Stack:**
- GitHub Actions o GitLab CI
- Docker build automation
- Helm charts para despliegue
- ArgoCD para GitOps

**Pipeline:**
```
1. Commit → Trigger
2. Lint & Unit Tests
3. Build Docker images
4. Integration Tests
5. Security Scan (Trivy)
6. Push to registry
7. Deploy to staging
8. Smoke tests
9. Deploy to production (manual approval)
```

#### Fase 6: Multi-Region y HA

**Objetivo**: Despliegue en múltiples regiones con failover

**Features:**
- Kafka MirrorMaker 2 para replicación cross-region
- GeoDNS para routing
- Active-active o active-passive setup
- Data replication con Postgres replication

### Extensibilidad del Diseño

#### Agregar Nuevo Data Source

**Ejemplo**: Agregar FlightRadar24 como fuente adicional

1. **Crear nueva entidad** (si el modelo difiere):
```javascript
// src/domain/entities/FlightRadar24State.js
export class FlightRadar24State extends FlightState {
  constructor(data) {
    super(data);
    this.flightRadar24Id = data.id;
  }
}
```

2. **Implementar adapter**:
```javascript
// src/infrastructure/adapters/FlightRadar24Adapter.js
export class FlightRadar24Adapter {
  async getAllFlightStates() {
    // Lógica para consumir API de FlightRadar24
  }
}
```

3. **Configurar en index.js**:
```javascript
const flightRadar24Adapter = new FlightRadar24Adapter(config);
const flightDataService = new FlightDataService(
  flightRadar24Adapter,  // Cambiar adapter
  kafkaAdapter,
  logger
);
```

#### Agregar Nuevo Message Broker

**Ejemplo**: Reemplazar Kafka con RabbitMQ o AWS Kinesis

1. **Implementar puertos para nuevo broker**:
```javascript
// src/infrastructure/adapters/RabbitMQProducerAdapter.js
export class RabbitMQProducerAdapter {
  async publishFlightStates(states) {
    // Lógica para publicar en RabbitMQ
  }
}
```

2. **No cambiar dominio ni aplicación**: Solo reemplazar adapter en configuración

#### Agregar Procesamiento Adicional

**Ejemplo**: Stream processing con Kafka Streams

```javascript
// Nueva aplicación: opensky-processor
const stream = kafka.stream('flight-states');

stream
  .filter(flight => flight.altitude > 10000)
  .map(flight => enrichWithWeather(flight))
  .to('enriched-flights');
```

### Contribuciones Bienvenidas

Áreas donde contribuciones son especialmente útiles:

1. **Tests**: Implementar suite completa de tests unitarios/integración
2. **Documentación**: Mejorar docs, agregar ejemplos, tutoriales
3. **Monitoring**: Dashboards adicionales, alertas más sofisticadas
4. **Performance**: Optimizaciones de procesamiento y serialización
5. **Features**: Implementar cualquier item del roadmap

---

## 🤝 Contribuciones

Este proyecto acepta contribuciones siguiendo las mejores prácticas de Open Source.

### Cómo Contribuir

1. **Fork el repositorio**
2. **Crear branch de feature**:
   ```bash
   git checkout -b feature/mi-nueva-feature
   ```
3. **Hacer commits con mensajes descriptivos**:
   ```bash
   git commit -m "feat: agregar soporte para PostgreSQL repository

   - Implementar PostgresRepositoryAdapter
   - Agregar migraciones de base de datos
   - Tests de integración con Testcontainers"
   ```
4. **Push a tu fork**:
   ```bash
   git push origin feature/mi-nueva-feature
   ```
5. **Abrir Pull Request** con descripción detallada

### Convenciones de Código

- **Estilo**: Seguir guía de estilo de Airbnb (JavaScript)
- **Commits**: Convenciones de [Conventional Commits](https://www.conventionalcommits.org/)
- **Branches**: `feature/*`, `bugfix/*`, `hotfix/*`, `docs/*`
- **Tests**: Todos los PRs deben incluir tests

### Code Review Process

1. Al menos 1 approval requerido
2. CI/CD pipeline debe pasar
3. Sin merge conflicts
4. Documentación actualizada

---

## 📄 Licencia

Este proyecto está licenciado bajo la **MIT License**.

```
MIT License

Copyright (c) 2025 Joel Paez Rodriguez

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```

---

## 📞 Contacto y Soporte

### Autor
**Joel Paez Rodriguez**
Taller Práctico No. 2 - Modernización de Aplicaciones

### Repositorio
[https://github.com/tu-usuario/hexagonal-keda-strimzi](https://github.com/tu-usuario/hexagonal-keda-strimzi)

### Reporte de Issues
[https://github.com/tu-usuario/hexagonal-keda-strimzi/issues](https://github.com/tu-usuario/hexagonal-keda-strimzi/issues)

### Documentación Adicional
- [OpenSky Network API Docs](https://openskynetwork.github.io/opensky-api/)
- [KafkaJS Documentation](https://kafka.js.org/)
- [Strimzi Documentation](https://strimzi.io/documentation/)
- [KEDA Documentation](https://keda.sh/docs/)
- [Kubernetes Documentation](https://kubernetes.io/docs/)

---

## 🎓 Agradecimientos

- **OpenSky Network** por proveer API pública de datos de vuelos
- **Strimzi Project** por el excelente operador de Kafka
- **KEDA Community** por la solución de auto-escalamiento event-driven
- **Node.js & KafkaJS Communities** por las herramientas y soporte

---

<div align="center">

**⭐ Si este proyecto te resultó útil, considera darle una estrella en GitHub ⭐**

---

**Desarrollado con ❤️ para la modernización de aplicaciones empresariales**

*OpenSky Flight Data Streaming Platform - Cloud-Native Event-Driven Architecture*

</div>
