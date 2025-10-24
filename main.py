#!/usr/bin/env python3
"""
NMEA Network Terminal - FastAPI + WebSocket Backend
Network-focused debugging with comprehensive diagnostics
"""

import asyncio
import socket
import datetime
import time
import struct
from typing import Optional, Set, Dict, List
from contextlib import asynccontextmanager
from collections import deque

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, FileResponse
from fastapi.staticfiles import StaticFiles
import uvicorn


class ConnectionManager:
    """Manages WebSocket connections for real-time updates"""
    def __init__(self):
        self.active_connections: Set[WebSocket] = set()

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.add(websocket)

    def disconnect(self, websocket: WebSocket):
        self.active_connections.discard(websocket)

    async def broadcast(self, message: dict):
        """Send message to all connected clients"""
        disconnected = set()
        for connection in self.active_connections:
            try:
                await connection.send_json(message)
            except:
                disconnected.add(connection)
        
        # Clean up disconnected clients
        self.active_connections -= disconnected


class NMEAListener:
    """Handles UDP/TCP listening with comprehensive network diagnostics"""
    def __init__(self, manager: ConnectionManager, listener_id: str):
        self.manager = manager
        self.listener_id = listener_id  # Unique identifier for this listener
        self.listening = False
        self.task: Optional[asyncio.Task] = None
        self.sock: Optional[socket.socket] = None
        self.packet_count = 0

        # Network statistics
        self.total_bytes = 0
        self.last_packet_time = None
        self.packet_intervals = deque(maxlen=100)  # Last 100 intervals
        self.packet_sizes = deque(maxlen=100)
        self.start_time = None
        self.last_source = None
        self.source_port_changes = 0

        # Configuration
        self.listen_ip = None
        self.listen_port = None
        self.mode = None
        
    async def start(self, listen_ip: str, listen_port: int, mode: str):
        """Start listening for NMEA data"""
        if self.listening:
            await self.stop()

        self.listen_ip = listen_ip
        self.listen_port = listen_port
        self.mode = mode

        self.listening = True
        self.packet_count = 0
        self.total_bytes = 0
        self.last_packet_time = None
        self.packet_intervals.clear()
        self.packet_sizes.clear()
        self.start_time = time.time()
        self.last_source = None
        self.source_port_changes = 0

        # Get local network info
        local_ips = self._get_local_ips()

        await self.manager.broadcast({
            "type": "status",
            "status": "starting",
            "listener_id": self.listener_id,
            "message": f"Starting {mode} listener on {listen_ip}:{listen_port}",
            "network_info": {
                "local_ips": local_ips,
                "listen_address": f"{listen_ip}:{listen_port}",
                "mode": mode
            }
        })
        
        if mode == "UDP":
            self.task = asyncio.create_task(self._listen_udp(listen_ip, listen_port))
        else:
            self.task = asyncio.create_task(self._listen_tcp(listen_ip, listen_port))
    
    def _get_local_ips(self) -> List[str]:
        """Get all local IP addresses (cross-platform)"""
        ips = []
        try:
            # Get hostname and primary IP
            hostname = socket.gethostname()
            try:
                primary_ip = socket.gethostbyname(hostname)
                ips.append(f"{hostname}: {primary_ip}")
            except:
                pass

            # Try to get all interfaces using socket.getaddrinfo (cross-platform)
            try:
                # Get all addresses for the hostname
                addr_info = socket.getaddrinfo(hostname, None)
                seen_ips = set()
                for info in addr_info:
                    ip = info[4][0]
                    # Filter out IPv6 and localhost
                    if ':' not in ip and ip != '127.0.0.1' and ip not in seen_ips:
                        seen_ips.add(ip)
                        if not any(ip in existing for existing in ips):
                            ips.append(f"Interface: {ip}")
            except:
                pass

            # Try psutil if available (most comprehensive, cross-platform)
            try:
                import psutil
                for interface_name, addresses in psutil.net_if_addrs().items():
                    for address in addresses:
                        if address.family == socket.AF_INET:  # IPv4 only
                            ip = address.address
                            if ip != '127.0.0.1' and not any(ip in existing for existing in ips):
                                ips.append(f"{interface_name}: {ip}")
            except ImportError:
                pass  # psutil not installed
            except:
                pass

        except Exception as e:
            ips.append(f"Error detecting interfaces: {str(e)}")

        if not ips:
            ips = ["Unable to detect network interfaces"]

        return ips
    
    async def stop(self):
        """Stop listening"""
        self.listening = False
        if self.sock:
            try:
                self.sock.close()
            except:
                pass
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
        
        # Send final statistics
        duration = time.time() - self.start_time if self.start_time else 0
        avg_rate = self.total_bytes / duration if duration > 0 else 0
        
        await self.manager.broadcast({
            "type": "status",
            "status": "stopped",
            "listener_id": self.listener_id,
            "message": f"Listener stopped. Total: {self.packet_count} packets, {self.total_bytes} bytes in {duration:.1f}s (avg: {avg_rate:.1f} B/s)"
        })
    
    def _calculate_stats(self) -> Dict:
        """Calculate network statistics"""
        stats = {
            "packet_count": self.packet_count,
            "total_bytes": self.total_bytes,
            "avg_packet_size": sum(self.packet_sizes) / len(self.packet_sizes) if self.packet_sizes else 0,
            "min_packet_size": min(self.packet_sizes) if self.packet_sizes else 0,
            "max_packet_size": max(self.packet_sizes) if self.packet_sizes else 0,
            "avg_interval_ms": sum(self.packet_intervals) / len(self.packet_intervals) if self.packet_intervals else 0,
            "min_interval_ms": min(self.packet_intervals) if self.packet_intervals else 0,
            "max_interval_ms": max(self.packet_intervals) if self.packet_intervals else 0,
            "source_port_changes": self.source_port_changes
        }
        
        # Calculate data rate
        if self.start_time:
            duration = time.time() - self.start_time
            stats["data_rate_bps"] = self.total_bytes / duration if duration > 0 else 0
            stats["packet_rate_pps"] = self.packet_count / duration if duration > 0 else 0
        else:
            stats["data_rate_bps"] = 0
            stats["packet_rate_pps"] = 0
        
        return stats
    
    async def _listen_udp(self, listen_ip: str, listen_port: int):
        """UDP listening loop with network diagnostics"""
        try:
            # Create socket in thread executor to avoid blocking
            loop = asyncio.get_event_loop()
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.sock.settimeout(0.5)
            
            # Get socket buffer sizes
            recv_buffer = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)
            
            self.sock.bind((listen_ip, listen_port))
            sock_name = self.sock.getsockname()

            # Get local network info
            local_ips = self._get_local_ips()

            await self.manager.broadcast({
                "type": "status",
                "status": "listening",
                "listener_id": self.listener_id,
                "message": f"✓ UDP listening on {sock_name[0]}:{sock_name[1]}",
                "socket_info": {
                    "recv_buffer_size": recv_buffer,
                    "protocol": "UDP",
                    "bound_address": f"{sock_name[0]}:{sock_name[1]}"
                },
                "network_info": {
                    "local_ips": local_ips,
                    "listen_address": f"{sock_name[0]}:{sock_name[1]}",
                    "mode": "UDP"
                }
            })
            
            while self.listening:
                try:
                    # Receive in executor to avoid blocking event loop
                    data, addr = await loop.run_in_executor(
                        None, self.sock.recvfrom, 4096
                    )
                    
                    # Calculate timing
                    current_time = time.time()
                    interval_ms = 0
                    if self.last_packet_time:
                        interval_ms = (current_time - self.last_packet_time) * 1000
                        self.packet_intervals.append(interval_ms)
                    self.last_packet_time = current_time
                    
                    # Track statistics
                    self.packet_count += 1
                    self.total_bytes += len(data)
                    self.packet_sizes.append(len(data))
                    
                    # Detect source port changes
                    current_source = f"{addr[0]}:{addr[1]}"
                    if self.last_source and self.last_source != current_source:
                        self.source_port_changes += 1
                        await self.manager.broadcast({
                            "type": "warning",
                            "listener_id": self.listener_id,
                            "message": f"⚠️ Source changed: {self.last_source} → {current_source}"
                        })
                    self.last_source = current_source
                    
                    timestamp = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                    
                    # Decode data
                    try:
                        decoded = data.decode('ascii', errors='ignore')
                        lines = [line.strip() for line in decoded.strip().split('\n') if line.strip()]
                    except:
                        lines = []
                    
                    # Create hex dump
                    hex_dump = self._create_hex_dump(data)
                    
                    # Calculate current stats
                    stats = self._calculate_stats()
                    
                    await self.manager.broadcast({
                        "type": "data",
                        "listener_id": self.listener_id,
                        "timestamp": timestamp,
                        "source": f"{addr[0]}:{addr[1]}",
                        "source_ip": addr[0],
                        "source_port": addr[1],
                        "packet_num": self.packet_count,
                        "data": lines,
                        "bytes": len(data),
                        "hex_dump": hex_dump,
                        "interval_ms": round(interval_ms, 2),
                        "stats": stats
                    })
                    
                except socket.timeout:
                    await asyncio.sleep(0.1)
                    continue
                except Exception as e:
                    if self.listening:
                        await self.manager.broadcast({
                            "type": "error",
                            "listener_id": self.listener_id,
                            "message": f"UDP error: {str(e)}"
                        })
                    break
                    
        except Exception as e:
            await self.manager.broadcast({
                "type": "error",
                "listener_id": self.listener_id,
                "message": f"Failed to start UDP: {str(e)}"
            })
        finally:
            if self.sock:
                self.sock.close()
    
    def _create_hex_dump(self, data: bytes, width: int = 16) -> List[str]:
        """Create hex dump with ASCII representation"""
        lines = []
        for i in range(0, len(data), width):
            chunk = data[i:i+width]
            
            # Offset
            offset = f"{i:08x}"
            
            # Hex bytes
            hex_part = ' '.join(f"{b:02x}" for b in chunk)
            hex_part = hex_part.ljust(width * 3 - 1)
            
            # ASCII representation
            ascii_part = ''.join(chr(b) if 32 <= b < 127 else '.' for b in chunk)
            
            lines.append(f"{offset}  {hex_part}  |{ascii_part}|")
        
        return lines
    
    async def _listen_tcp(self, listen_ip: str, listen_port: int):
        """TCP listening loop with connection state tracking"""
        try:
            loop = asyncio.get_event_loop()
            self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            self.sock.settimeout(0.5)
            
            # Get socket buffer sizes
            recv_buffer = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF)
            send_buffer = self.sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF)
            
            self.sock.bind((listen_ip, listen_port))
            sock_name = self.sock.getsockname()

            self.sock.listen(1)

            # Get local network info
            local_ips = self._get_local_ips()

            await self.manager.broadcast({
                "type": "status",
                "status": "listening",
                "listener_id": self.listener_id,
                "message": f"✓ TCP listening on {sock_name[0]}:{sock_name[1]}",
                "socket_info": {
                    "recv_buffer_size": recv_buffer,
                    "send_buffer_size": send_buffer,
                    "protocol": "TCP",
                    "bound_address": f"{sock_name[0]}:{sock_name[1]}",
                    "state": "LISTEN"
                },
                "network_info": {
                    "local_ips": local_ips,
                    "listen_address": f"{sock_name[0]}:{sock_name[1]}",
                    "mode": "TCP"
                }
            })
            
            while self.listening:
                try:
                    conn, addr = await loop.run_in_executor(None, self.sock.accept)
                    connection_time = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                    
                    await self.manager.broadcast({
                        "type": "tcp_event",
                        "listener_id": self.listener_id,
                        "event": "ESTABLISHED",
                        "timestamp": connection_time,
                        "message": f"✓✓✓ TCP Connection ESTABLISHED from {addr[0]}:{addr[1]}",
                        "remote_address": f"{addr[0]}:{addr[1]}"
                    })
                    
                    conn.settimeout(0.5)
                    
                    # Reset timing for this connection
                    self.last_packet_time = None
                    
                    while self.listening:
                        try:
                            data = await loop.run_in_executor(None, conn.recv, 4096)
                            if not data:
                                # Connection closed by remote
                                close_time = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                                await self.manager.broadcast({
                                    "type": "tcp_event",
                                    "listener_id": self.listener_id,
                                    "event": "CLOSED",
                                    "timestamp": close_time,
                                    "message": f"Connection closed by remote {addr[0]}:{addr[1]} (FIN received)",
                                    "remote_address": f"{addr[0]}:{addr[1]}"
                                })
                                break
                            
                            # Calculate timing
                            current_time = time.time()
                            interval_ms = 0
                            if self.last_packet_time:
                                interval_ms = (current_time - self.last_packet_time) * 1000
                                self.packet_intervals.append(interval_ms)
                            self.last_packet_time = current_time
                            
                            # Track statistics
                            self.packet_count += 1
                            self.total_bytes += len(data)
                            self.packet_sizes.append(len(data))
                            
                            timestamp = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                            
                            # Decode data
                            try:
                                decoded = data.decode('ascii', errors='ignore')
                                lines = [line.strip() for line in decoded.strip().split('\n') if line.strip()]
                            except:
                                lines = []
                            
                            # Create hex dump
                            hex_dump = self._create_hex_dump(data)
                            
                            # Calculate current stats
                            stats = self._calculate_stats()
                            
                            await self.manager.broadcast({
                                "type": "data",
                                "listener_id": self.listener_id,
                                "timestamp": timestamp,
                                "source": f"{addr[0]}:{addr[1]}",
                                "source_ip": addr[0],
                                "source_port": addr[1],
                                "packet_num": self.packet_count,
                                "data": lines,
                                "bytes": len(data),
                                "hex_dump": hex_dump,
                                "interval_ms": round(interval_ms, 2),
                                "stats": stats,
                                "protocol": "TCP"
                            })
                            
                        except socket.timeout:
                            await asyncio.sleep(0.1)
                            continue
                        except Exception as e:
                            error_time = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                            await self.manager.broadcast({
                                "type": "tcp_event",
                                "listener_id": self.listener_id,
                                "event": "ERROR",
                                "timestamp": error_time,
                                "message": f"TCP error on connection from {addr[0]}:{addr[1]}: {str(e)}",
                                "remote_address": f"{addr[0]}:{addr[1]}"
                            })
                            break
                    
                    conn.close()
                    close_time = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                    await self.manager.broadcast({
                        "type": "tcp_event",
                        "listener_id": self.listener_id,
                        "event": "CLOSED",
                        "timestamp": close_time,
                        "message": f"Connection to {addr[0]}:{addr[1]} closed",
                        "remote_address": f"{addr[0]}:{addr[1]}"
                    })
                    
                except socket.timeout:
                    await asyncio.sleep(0.1)
                    continue
                    
        except Exception as e:
            await self.manager.broadcast({
                "type": "error",
                "listener_id": self.listener_id,
                "message": f"Failed to start TCP: {str(e)}"
            })
        finally:
            if self.sock:
                self.sock.close()


class NMEATransmitter:
    """Handles NMEA transmission (HDT simulator)"""
    def __init__(self, manager: ConnectionManager):
        self.manager = manager
        self.transmitting = False
        self.task: Optional[asyncio.Task] = None
        self.tx_count = 0
    
    async def start(self, target_ip: str, target_port: int, mode: str, 
                   heading: float, interval: float):
        """Start transmitting HDT messages"""
        if self.transmitting:
            await self.stop()
        
        self.transmitting = True
        self.tx_count = 0
        
        await self.manager.broadcast({
            "type": "tx_status",
            "status": "starting",
            "message": f"Starting {mode} transmitter to {target_ip}:{target_port}"
        })
        
        if mode == "UDP":
            self.task = asyncio.create_task(
                self._transmit_udp(target_ip, target_port, heading, interval)
            )
        else:
            self.task = asyncio.create_task(
                self._transmit_tcp(target_ip, target_port, heading, interval)
            )
    
    async def stop(self):
        """Stop transmitting"""
        self.transmitting = False
        if self.task:
            self.task.cancel()
            try:
                await self.task
            except asyncio.CancelledError:
                pass
        
        await self.manager.broadcast({
            "type": "tx_status",
            "status": "stopped",
            "message": "Transmitter stopped"
        })
    
    def _calculate_checksum(self, sentence: str) -> str:
        """Calculate NMEA checksum"""
        checksum = 0
        for char in sentence:
            checksum ^= ord(char)
        return f"{checksum:02X}"
    
    def _create_hdt_message(self, heading: float) -> str:
        """Create HDT NMEA message"""
        sentence = f"HEHDT,{heading:.1f},T"
        checksum = self._calculate_checksum(sentence)
        return f"${sentence}*{checksum}\r\n"
    
    async def _transmit_udp(self, target_ip: str, target_port: int, 
                           heading: float, interval: float):
        """UDP transmission loop"""
        try:
            loop = asyncio.get_event_loop()
            sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            
            await self.manager.broadcast({
                "type": "tx_status",
                "status": "transmitting",
                "message": f"✓ Transmitting UDP to {target_ip}:{target_port}"
            })
            
            while self.transmitting:
                message = self._create_hdt_message(heading)
                
                try:
                    await loop.run_in_executor(
                        None, sock.sendto, message.encode('ascii'), 
                        (target_ip, target_port)
                    )
                    
                    self.tx_count += 1
                    timestamp = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                    
                    await self.manager.broadcast({
                        "type": "tx_data",
                        "timestamp": timestamp,
                        "packet_num": self.tx_count,
                        "data": message.strip(),
                        "target": f"{target_ip}:{target_port}"
                    })
                    
                except Exception as e:
                    await self.manager.broadcast({
                        "type": "error",
                        "message": f"TX error: {str(e)}"
                    })
                
                await asyncio.sleep(interval)
            
            sock.close()
            
        except Exception as e:
            await self.manager.broadcast({
                "type": "error",
                "message": f"Failed to start UDP transmitter: {str(e)}"
            })
    
    async def _transmit_tcp(self, target_ip: str, target_port: int,
                           heading: float, interval: float):
        """TCP transmission loop"""
        try:
            loop = asyncio.get_event_loop()
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5.0)
            
            await loop.run_in_executor(None, sock.connect, (target_ip, target_port))
            
            await self.manager.broadcast({
                "type": "tx_status",
                "status": "transmitting",
                "message": f"✓ Connected TCP to {target_ip}:{target_port}"
            })
            
            while self.transmitting:
                message = self._create_hdt_message(heading)
                
                try:
                    await loop.run_in_executor(None, sock.send, message.encode('ascii'))
                    
                    self.tx_count += 1
                    timestamp = datetime.datetime.now().strftime("%H:%M:%S.%f")[:-3]
                    
                    await self.manager.broadcast({
                        "type": "tx_data",
                        "timestamp": timestamp,
                        "packet_num": self.tx_count,
                        "data": message.strip(),
                        "target": f"{target_ip}:{target_port}"
                    })
                    
                except Exception as e:
                    await self.manager.broadcast({
                        "type": "error",
                        "message": f"TX error: {str(e)}"
                    })
                    break
                
                await asyncio.sleep(interval)
            
            sock.close()
            
        except Exception as e:
            await self.manager.broadcast({
                "type": "error",
                "message": f"Failed to connect TCP: {str(e)}"
            })


class ListenerManager:
    """Manages multiple concurrent NMEA listeners"""
    def __init__(self, connection_manager: ConnectionManager):
        self.connection_manager = connection_manager
        self.listeners: Dict[str, NMEAListener] = {}

    def _generate_listener_id(self, listen_ip: str, listen_port: int, mode: str) -> str:
        """Generate unique listener ID"""
        return f"{mode.lower()}_{listen_ip}_{listen_port}"

    async def add_listener(self, listen_ip: str, listen_port: int, mode: str) -> Dict:
        """Add and start a new listener"""
        listener_id = self._generate_listener_id(listen_ip, listen_port, mode)

        # Check if already exists
        if listener_id in self.listeners:
            return {
                "success": False,
                "error": f"Listener already exists for {mode} {listen_ip}:{listen_port}"
            }

        # Create new listener
        listener = NMEAListener(self.connection_manager, listener_id)
        self.listeners[listener_id] = listener

        try:
            await listener.start(listen_ip, listen_port, mode)
            return {
                "success": True,
                "listener_id": listener_id,
                "config": {
                    "ip": listen_ip,
                    "port": listen_port,
                    "mode": mode
                }
            }
        except Exception as e:
            # Remove failed listener
            del self.listeners[listener_id]
            return {
                "success": False,
                "error": str(e)
            }

    async def remove_listener(self, listener_id: str) -> Dict:
        """Stop and remove a listener"""
        if listener_id not in self.listeners:
            return {
                "success": False,
                "error": f"Listener {listener_id} not found"
            }

        listener = self.listeners[listener_id]
        await listener.stop()
        del self.listeners[listener_id]

        return {
            "success": True,
            "listener_id": listener_id
        }

    async def get_all_listeners(self) -> List[Dict]:
        """Get info about all active listeners"""
        result = []
        for listener_id, listener in self.listeners.items():
            result.append({
                "listener_id": listener_id,
                "ip": listener.listen_ip,
                "port": listener.listen_port,
                "mode": listener.mode,
                "listening": listener.listening,
                "packet_count": listener.packet_count,
                "total_bytes": listener.total_bytes
            })
        return result

    async def stop_all(self):
        """Stop all listeners"""
        for listener in self.listeners.values():
            await listener.stop()
        self.listeners.clear()


# Global instances
manager = ConnectionManager()
listener_manager = ListenerManager(manager)
transmitter = NMEATransmitter(manager)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Startup and shutdown"""
    yield
    # Cleanup on shutdown
    await listener_manager.stop_all()
    await transmitter.stop()


app = FastAPI(lifespan=lifespan)


@app.get("/", response_class=HTMLResponse)
async def get_interface():
    """Serve the web interface"""
    with open("./index.html", "r", encoding="utf-8") as f:
        return f.read()


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """WebSocket endpoint for real-time updates"""
    await manager.connect(websocket)
    try:
        # Send current listeners on connect
        listeners = await listener_manager.get_all_listeners()
        await websocket.send_json({
            "type": "listeners_list",
            "listeners": listeners
        })

        while True:
            # Receive commands from client
            data = await websocket.receive_json()

            if data["action"] == "add_listener":
                result = await listener_manager.add_listener(
                    data["listen_ip"],
                    data["listen_port"],
                    data["mode"]
                )
                await manager.broadcast({
                    "type": "listener_added",
                    **result
                })

            elif data["action"] == "remove_listener":
                result = await listener_manager.remove_listener(data["listener_id"])
                await manager.broadcast({
                    "type": "listener_removed",
                    **result
                })

            elif data["action"] == "get_listeners":
                listeners = await listener_manager.get_all_listeners()
                await websocket.send_json({
                    "type": "listeners_list",
                    "listeners": listeners
                })

            elif data["action"] == "start_transmit":
                await transmitter.start(
                    data["target_ip"],
                    data["target_port"],
                    data["mode"],
                    data["heading"],
                    data["interval"]
                )

            elif data["action"] == "stop_transmit":
                await transmitter.stop()

    except WebSocketDisconnect:
        manager.disconnect(websocket)


if __name__ == "__main__":
    print("=" * 60)
    print("NMEA Network Terminal - Web Interface")
    print("=" * 60)
    print("\n🌐 Open in browser: http://localhost:8000")
    print("\nPress Ctrl+C to stop\n")
    
    uvicorn.run(app, host="0.0.0.0", port=8000, log_level="warning")


