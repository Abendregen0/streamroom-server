import json
import logging
from typing import Dict, List, Any
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import ValidationError

# Configuración del registro de eventos (Logging) para producción
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("SignalingServer")

app = FastAPI(title="WebRTC Signaling Server Pro")

# Configurar CORS (Crítico cuando el frontend y backend están en dominios distintos)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],  # En producción, cambia "*" por la URL de tu frontend
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

class ConnectionManager:
    def __init__(self):
        # Mapeo: room_id -> {client_id: WebSocket}
        # Usar un diccionario anidado facilita buscar/eliminar clientes específicos
        self.active_rooms: Dict[str, Dict[str, WebSocket]] = {}

    async def connect(self, websocket: WebSocket, room_id: str, client_id: str):
        await websocket.accept()
        
        if room_id not in self.active_rooms:
            self.active_rooms[room_id] = {}
            logger.info(f"Sala creada: {room_id}")
            
        # Evitar identificadores duplicados en la misma sala
        if client_id in self.active_rooms[room_id]:
            logger.warning(f"El cliente {client_id} ya existe en la sala {room_id}. Sobrescribiendo conexión.")
            # Podríamos desconectar la anterior, pero para MVP simplemente la actualizamos
            
        self.active_rooms[room_id][client_id] = websocket
        logger.info(f"Cliente {client_id} conectado a la sala {room_id}. Total en sala: {len(self.active_rooms[room_id])}")

    def disconnect(self, room_id: str, client_id: str):
        if room_id in self.active_rooms and client_id in self.active_rooms[room_id]:
            del self.active_rooms[room_id][client_id]
            logger.info(f"Cliente {client_id} desconectado de la sala {room_id}")
            
            # Limpiar salas vacías
            if not self.active_rooms[room_id]:
                del self.active_rooms[room_id]
                logger.info(f"Sala {room_id} eliminada por inactividad.")

    async def broadcast(self, message: str, room_id: str, sender_id: str):
        """Envía un mensaje a todos en la sala excepto al remitente."""
        if room_id not in self.active_rooms:
            return

        dead_connections = []
        for target_id, connection in self.active_rooms[room_id].items():
            if target_id != sender_id:
                try:
                    await connection.send_text(message)
                except Exception as e:
                    logger.error(f"Error enviando mensaje a {target_id}: {e}")
                    # Marcamos la conexión para eliminarla si falla
                    dead_connections.append(target_id)
        
        # Limpiamos las conexiones que fallaron (ej. cierre abrupto de navegador)
        for dead_id in dead_connections:
            self.disconnect(room_id, dead_id)

    async def send_personal_message(self, message: str, websocket: WebSocket):
        """Útil para enviar errores o confirmaciones al propio usuario."""
        try:
            await websocket.send_text(message)
        except Exception as e:
            logger.error(f"Error enviando mensaje personal: {e}")

manager = ConnectionManager()

@app.websocket("/ws/{room_id}/{client_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str, client_id: str):
    await manager.connect(websocket, room_id, client_id)
    
    # Notificar a los demás que alguien entró (opcional, pero útil para la UI)
    join_msg = json.dumps({"type": "peer_joined", "client_id": client_id})
    await manager.broadcast(join_msg, room_id, client_id)

    try:
        while True:
            # Esperamos datos del cliente
            raw_data = await websocket.receive_text()
            
            try:
                # Validamos que sea JSON correcto para evitar crasheos si mandan basura
                json_data = json.loads(raw_data)
                
                # Opcional: Validar que el mensaje tenga un tipo esperado
                if "type" not in json_data:
                    logger.warning(f"Mensaje sin 'type' de {client_id}")
                    continue

                # Inyectamos el ID del remitente para que el frontend sepa de quién viene
                json_data["sender_id"] = client_id
                safe_data = json.dumps(json_data)
                
                # Retransmitimos
                await manager.broadcast(safe_data, room_id, client_id)
                
            except json.JSONDecodeError:
                logger.warning(f"Recibido payload no-JSON de {client_id}: {raw_data[:50]}...")
                await manager.send_personal_message(
                    json.dumps({"type": "error", "message": "Formato de mensaje inválido."}), 
                    websocket
                )

    except WebSocketDisconnect:
        logger.info(f"WebSocket cerrado limpiamente por {client_id}")
    except Exception as e:
        # Esto atrapa cualquier otro error (ej. caída de red a mitad de transmisión)
        logger.error(f"Error inesperado en WebSocket para {client_id}: {str(e)}")
    finally:
        # El bloque 'finally' asegura que SIEMPRE se limpie la conexión, pase lo que pase
        manager.disconnect(room_id, client_id)
        
        # Avisar a la sala que se desconectó para que cierren el P2P
        disconnect_msg = json.dumps({
            "type": "peer_disconnected", 
            "client_id": client_id
        })
        await manager.broadcast(disconnect_msg, room_id, client_id)

@app.get("/health")
async def health_check():
    """Endpoint útil para monitoreo en producción (saber si el server está vivo)."""
    return {
        "status": "online",
        "active_rooms": len(manager.active_rooms),
        "total_users": sum(len(users) for users in manager.active_rooms.values())
    }
