import express from 'express';
import http from 'http';
import { WebSocketServer, WebSocket } from 'ws';
import path from 'path';
import { timeStamp } from 'console';

interface IWebSocket extends WebSocket {
  id?: string;
  isAlive?: boolean;
}

interface IWSMessage {
    type: string;
    data: any;
    timestamp: number;
}

class WebsocketServer {
    private app: express.Application;
    private server: http.Server;
    private wss: WebSocketServer;
    private port: number;

    constructor(port: number = 8080) {
        this.port = port;
        this.app = express();
        this.server = http.createServer(this.app);
        this.wss = new WebSocketServer({ server: this.server })

        this.setupExpress();
        this.setupWebSocket();
        this.startServer();   
    }

    private setupExpress() {
        this.app.use(express.json());
        this.app.use(express.static(path.join(__dirname, '../public')));

        this.app.get('/', (_req, res) => {
            res.sendFile(path.join(__dirname, '../public/index.html'));
        })

        this.app.get('/health', (_req, res) => {
            res.json({status: 'ok', connections: this.wss.clients.size});
        })

        this.app.post('/api/broadcast', (req, res) => {
            const { message } = req.body;

            if (!message) {
                return res.status(400).json({message: '{ message } are required!'});
            }

            this.broadcastMessage({
                type: 'broadcast',
                data: message,
                timestamp: Date.now()
            })

            res.json({ success: true, message: 'Message broadcasted' });
        })
    }

    private setupWebSocket() {
        this.wss.on('connection', (ws: IWebSocket, _req) => {
            console.log('New connection...');
            ws.id = Math.random().toString(36).substring(7);
            ws.isAlive = true;

            const welcomeMessage: IWSMessage = {
                type: 'welcome',
                data: {
                    message: 'Welocme to chat!',
                    yourId: ws.id,
                    connections: this.wss.clients.size,
                },
                timestamp: Date.now()
            };

            ws.send(JSON.stringify(welcomeMessage));

            this.broadcastMessage({
                type: 'user_joined',
                data: {userId: ws.id, connections: this.wss.clients.size},
                timestamp: Date.now(),
            }, ws.id);

            ws.on('message', (data: Buffer) => {
                try {
                    const message: IWSMessage = JSON.parse(data.toString());
                    this.handleMessage(ws, message);
                } catch (e) {
                    ws.send(JSON.stringify({
                        type: 'error',
                        data: 'Invalid message format',
                        timestamp: Date.now()
                    }))
                }
            })

            ws.on('close', () => {
                console.log('Соединение закрыто!', ws.id);

                this.broadcastMessage({
                    type: 'user_left',
                    data: { userId: ws.id, connections: this.wss.clients.size - 1 },
                    timestamp: Date.now()
                }, ws.id);
            })

            ws.on('error', (error) => {
                console.error('WebSocket ошибка:', error);
            });

            ws.on('pong', () => {
                ws.isAlive = true;
            });
        })

        setInterval(() => {
            this.wss.clients.forEach((client: IWebSocket) => {
                if (!client.isAlive) {
                    console.log('Соединение разорвано по таймауту:', client.id);
                    return client.terminate();
                }
        
                client.isAlive = false;
                client.ping();
            });
        }, 30000);
    }

    private handleMessage(ws: IWebSocket, message: IWSMessage) {
        console.log('Сообщение от', ws.id, ':', message);

        switch (message.type) {
            case 'chat_message':
                const chatMessage: IWSMessage = {
                    type: 'chat_message',
                    data: {
                        userId: ws.id,
                        text: message.data.text,
                        timestamp: Date.now()
                    },
                    timestamp: Date.now()
                }

                this.broadcastMessage(chatMessage);
                break;
            
            case 'ping':
                ws.send(JSON.stringify({
                    type: 'pong',
                    data: 'pong',
                    timestamp: Date.now(),
                }))
                break;
            
            default:
                console.log('Unknown message type:', message.type);
                ws.send(JSON.stringify({
                    type: 'error',
                    data: 'Unknown message type',
                    timestamp: Date.now(),
                }));
        }
    }

    private broadcastMessage(message: IWSMessage, excludeId?: string) {
        const messageStr = JSON.stringify(message);

        this.wss.clients.forEach((client: IWebSocket) => {
            if (client.readyState === WebSocket.OPEN && client.id != excludeId) {
                client.send(messageStr);
            }
        })
    }

    private startServer() {
        this.server.listen(this.port, () => {
            console.log(`Server listened on port ${this.port}`);
        })
    }
}

const PORT = process.env.PORT || 8080;

new WebsocketServer(Number(PORT));