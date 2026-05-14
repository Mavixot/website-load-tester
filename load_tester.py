import asyncio
import aiohttp
import base64
import os
import ssl
import time
import statistics
import argparse
from collections import Counter, defaultdict
import random
import socket
import json
import sys
from datetime import datetime

class AdvancedLoadTester:
    def __init__(self):
        self.results = []
        self.status_counter = Counter()
        self.error_counter = Counter()
        self.latency_history = []
        self.start_time = None
        self.running = True
        
    async def http_worker(self, session, url, method, headers, data, duration):
        """Enhanced HTTP/HTTPS worker with various methods and headers"""
        end_time = time.time() + duration
        
        while time.time() < end_time and self.running:
            start = time.perf_counter()
            
            try:
                user_agents = [
                    'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
                    'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36',
                    'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36',
                ]
                
                headers['User-Agent'] = random.choice(user_agents)
                
                if method.upper() == 'GET':
                    async with session.get(url, headers=headers, ssl=False) as response:
                        await response.read()
                        status = response.status
                elif method.upper() == 'POST':
                    async with session.post(url, headers=headers, data=data, ssl=False) as response:
                        await response.read()
                        status = response.status
                else:
                    async with session.get(url, headers=headers, ssl=False) as response:
                        await response.read()
                        status = response.status
                
                latency = (time.perf_counter() - start) * 1000
                
                self.results.append(latency)
                self.status_counter[status] += 1
                
            except asyncio.TimeoutError:
                self.error_counter["Timeout"] += 1
            except aiohttp.ClientError as e:
                self.error_counter[str(type(e).__name__)] += 1
            except Exception as e:
                self.error_counter["Other"] += 1
                
            await asyncio.sleep(0)
    
    async def websocket_worker(self, ws_url, duration, origin=None):
        """WebSocket stress testing worker with proper headers"""
        end_time = time.time() + duration
        
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Origin': origin or 'https://scope.project-flight.com',
            'Cache-Control': 'no-cache',
            'Pragma': 'no-cache',
            'Connection': 'Upgrade',
            'Upgrade': 'websocket',
            'Sec-WebSocket-Version': '13',
            'Sec-WebSocket-Key': base64.b64encode(os.urandom(16)).decode('utf-8'),
        }
        
        ssl_context = ssl.create_default_context()
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE
        
        while time.time() < end_time and self.running:
            try:
                connector = aiohttp.TCPConnector(ssl=ssl_context)
                async with aiohttp.ClientSession(connector=connector) as session:
                    async with session.ws_connect(
                        ws_url, 
                        headers=headers,
                        timeout=10,
                        autoclose=True,
                        autoping=True,
                        verify_ssl=False,
                        compress=15
                    ) as ws:
                        self.status_counter["WS_CONNECTED"] += 1
                        
                        # Send initial ping
                        await ws.send_str('ping')
                        
                        # Receive messages for a few seconds
                        receive_end = time.time() + 3
                        while time.time() < receive_end and self.running:
                            try:
                                msg = await ws.receive(timeout=1)
                                if msg.type == aiohttp.WSMsgType.TEXT:
                                    self.status_counter["WS_MESSAGE_RECEIVED"] += 1
                                elif msg.type == aiohttp.WSMsgType.ERROR:
                                    self.error_counter["WS_ERROR"] += 1
                                    break
                            except asyncio.TimeoutError:
                                await ws.send_str('ping')
                                self.status_counter["WS_PING_SENT"] += 1
                                
                        await ws.close()
                        self.status_counter["WS_CLOSED"] += 1
                        
            except aiohttp.ClientConnectorError as e:
                self.error_counter["WS_CONNECTOR_ERROR"] += 1
            except aiohttp.ClientResponseError as e:
                if e.status == 403:
                    self.error_counter["WS_FORBIDDEN_Cloudflare"] += 1
                else:
                    self.error_counter[f"WS_HTTP_{e.status}"] += 1
            except aiohttp.WSServerHandshakeError:
                self.error_counter["WS_HANDSHAKE_FAILED"] += 1
            except asyncio.TimeoutError:
                self.error_counter["WS_TIMEOUT"] += 1
            except Exception as e:
                self.error_counter[f"WS_{type(e).__name__}"] += 1
                
            # Reduced delay for more aggressive testing
            await asyncio.sleep(0.1)
    
    async def tcp_worker(self, target_host, target_port, duration, packet_size):
        """TCP worker"""
        end_time = time.time() + duration
        
        while time.time() < end_time and self.running:
            start = time.perf_counter()
            
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5)
                sock.connect((target_host, target_port))
                sock.send(b'GET / HTTP/1.1\r\nHost: ' + target_host.encode() + b'\r\n\r\n')
                sock.close()
                
                latency = (time.perf_counter() - start) * 1000
                self.results.append(latency)
                self.status_counter["TCP_SUCCESS"] += 1
                
            except Exception as e:
                self.error_counter[f"TCP_{type(e).__name__}"] += 1
                
            await asyncio.sleep(0)
    
    async def udp_worker(self, target_host, target_port, duration, packet_size):
        """UDP worker"""
        end_time = time.time() + duration
        
        while time.time() < end_time and self.running:
            start = time.perf_counter()
            
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                sock.sendto(b'GET / HTTP/1.1\r\nHost: ' + target_host.encode() + b'\r\n\r\n', (target_host, target_port))
                
                latency = (time.perf_counter() - start) * 1000
                self.results.append(latency)
                self.status_counter["UDP_SENT"] += 1
                
            except Exception as e:
                self.error_counter[f"UDP_{type(e).__name__}"] += 1
                
            await asyncio.sleep(0)
    
    def percentile(self, data, p):
        if not data:
            return 0
        data_sorted = sorted(data)
        index = int(len(data_sorted) * p / 100)
        index = min(index, len(data_sorted) - 1)
        return data_sorted[index]
    
    def print_summary(self, total_time):
        total_requests = sum(self.status_counter.values())
        
        if not self.results and not self.status_counter:
            print("\nNo successful requests.")
            if self.error_counter:
                print("\n--- Errors ---")
                for err, count in self.error_counter.items():
                    print(f"  {err}: {count}")
            return
        
        print("\n" + "="*60)
        print(" LOAD TEST RESULTS ")
        print("="*60)
        
        print(f"\nTest Duration: {total_time:.2f} seconds")
        print(f"Total Connections: {total_requests:,}")
        if self.results:
            print(f"Requests/sec:   {len(self.results) / total_time:.2f}")
        
        if self.results:
            print("\n--- Latency Statistics (ms) ---")
            print(f"Average: {statistics.mean(self.results):.2f}")
            print(f"Median:  {statistics.median(self.results):.2f}")
            print(f"P95:     {self.percentile(self.results, 95):.2f}")
            print(f"P99:     {self.percentile(self.results, 99):.2f}")
            print(f"Min:     {min(self.results):.2f}")
            print(f"Max:     {max(self.results):.2f}")
        
        print("\n--- Status ---")
        for code, count in sorted(self.status_counter.items()):
            print(f"  {code}: {count:,}")
        
        if self.error_counter:
            print("\n--- Errors ---")
            for err, count in sorted(self.error_counter.items()):
                print(f"  {err}: {count:,}")
        
        print("\n" + "="*60 + "\n")
    
    async def run_test(self, args):
        """Main test orchestrator"""
        connector = aiohttp.TCPConnector(limit=args.concurrency * 2, limit_per_host=args.concurrency)
        
        if args.protocol in ['tcp', 'udp']:
            host_parts = args.url.replace('http://', '').replace('https://', '').split(':')
            target_host = host_parts[0]
            target_port = int(host_parts[1]) if len(host_parts) > 1 else 80
        else:
            target_host = None
            target_port = None
        
        async with aiohttp.ClientSession(connector=connector) as session:
            tasks = []
            
            for i in range(args.concurrency):
                if args.protocol == 'http' or args.protocol == 'https':
                    task = self.http_worker(
                        session=session,
                        url=args.url,
                        method=args.method,
                        headers={'Accept': '*/*'},
                        data=args.data,
                        duration=args.duration
                    )
                elif args.protocol == 'ws':
                    task = self.websocket_worker(
                        ws_url=args.url,
                        duration=args.duration,
                        origin=args.origin if hasattr(args, 'origin') else None
                    )
                elif args.protocol == 'tcp':
                    task = self.tcp_worker(
                        target_host=target_host,
                        target_port=target_port,
                        duration=args.duration,
                        packet_size=args.packet_size
                    )
                elif args.protocol == 'udp':
                    task = self.udp_worker(
                        target_host=target_host,
                        target_port=target_port,
                        duration=args.duration,
                        packet_size=args.packet_size
                    )
                else:
                    task = self.http_worker(session, args.url, 'GET', {}, None, args.duration)
                
                tasks.append(task)
            
            self.start_time = time.time()
            
            try:
                await asyncio.gather(*tasks)
            except KeyboardInterrupt:
                print("\n\n[!] Test interrupted by user")
                self.running = False
            finally:
                ended = time.time()
                self.print_summary(ended - self.start_time)

def main():
    parser = argparse.ArgumentParser(description="Advanced Load Testing Tool")
    
    parser.add_argument("--url", required=True, help="Target URL")
    parser.add_argument("--concurrency", type=int, default=50, help="Number of concurrent connections")
    parser.add_argument("--duration", type=int, default=30, help="Test duration in seconds")
    parser.add_argument("--protocol", choices=['http', 'https', 'tcp', 'udp', 'ws'], default='http', help="Protocol")
    parser.add_argument("--method", choices=['GET', 'POST'], default='GET', help="HTTP method")
    parser.add_argument("--data", help="POST data")
    parser.add_argument("--packet_size", type=int, default=1024, help="Packet size for TCP/UDP")
    parser.add_argument("--origin", help="Origin header for WebSocket")
    
    args = parser.parse_args()
    
    print("="*60)
    print(" EXTREME LOAD TESTING TOOL ")
    print("="*60)
    print(f"\n[+] Target: {args.url}")
    print(f"[+] Protocol: {args.protocol.upper()}")
    print(f"[+] Concurrency: {args.concurrency}")
    print(f"[+] Duration: {args.duration} seconds")
    print("\n[!] WARNING: This is an EXTREME stress test!")
    print("[!] Press Ctrl+C to stop\n")
    
    tester = AdvancedLoadTester()
    
    try:
        asyncio.run(tester.run_test(args))
    except KeyboardInterrupt:
        pass

if __name__ == "__main__":
    main()