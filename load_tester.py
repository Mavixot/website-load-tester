import asyncio
import aiohttp
import base64
import os
import ssl
import time
import statistics
import argparse
from collections import Counter
import random
import socket
import json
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
                    'Mozilla/5.0 (iPhone; CPU iPhone OS 14_0 like Mac OS X) AppleWebKit/605.1.15'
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
                elif method.upper() == 'HEAD':
                    async with session.head(url, headers=headers, ssl=False) as response:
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
            'Cache-Control': 'no-cache',
            'Pragma': 'no-cache',
            'Connection': 'Upgrade',
            'Upgrade': 'websocket',
            'Sec-WebSocket-Version': '13',
            'Sec-WebSocket-Key': base64.b64encode(os.urandom(16)).decode('utf-8'),
        }

        if origin:
            headers['Origin'] = origin
        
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

                        await ws.send_str('ping')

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
                        
            except aiohttp.ClientConnectorError:
                self.error_counter["WS_CONNECTOR_ERROR"] += 1
            except aiohttp.ClientResponseError as e:
                if e.status == 403:
                    self.error_counter["WS_FORBIDDEN"] += 1
                else:
                    self.error_counter[f"WS_HTTP_{e.status}"] += 1
            except aiohttp.WSServerHandshakeError:
                self.error_counter["WS_HANDSHAKE_FAILED"] += 1
            except asyncio.TimeoutError:
                self.error_counter["WS_TIMEOUT"] += 1
            except Exception as e:
                self.error_counter[f"WS_{type(e).__name__}"] += 1
                
            await asyncio.sleep(0.1)
    
    async def tcp_worker(self, target_host, target_port, duration, packet_size):
        """TCP worker for raw TCP connections"""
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
        """UDP worker for raw UDP packet flooding"""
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
        """Calculate percentile of a list"""
        if not data:
            return 0
        data_sorted = sorted(data)
        index = int(len(data_sorted) * p / 100)
        index = min(index, len(data_sorted) - 1)
        return data_sorted[index]
    
    def print_summary(self, total_time):
        """Print detailed test results"""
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
            
            for _ in range(args.concurrency):
                if args.protocol in ['http', 'https']:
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
    parser = argparse.ArgumentParser(
        description="Advanced Load Testing Tool - HTTP/HTTPS/WebSocket/TCP/UDP Stress Testing",
        epilog="Example: python load_tester.py --url https://example.com --concurrency 100 --duration 60"
    )

    parser.add_argument("--url", required=True, help="Target URL (e.g., https://example.com or wss://example.com/ws)")
    parser.add_argument("--concurrency", type=int, default=50, help="Number of concurrent connections (default: 50)")
    parser.add_argument("--duration", type=int, default=30, help="Test duration in seconds (default: 30)")
    parser.add_argument("--protocol", choices=['http', 'https', 'tcp', 'udp', 'ws'], default='http', help="Protocol to use (default: http)")

    parser.add_argument("--method", choices=['GET', 'POST', 'HEAD'], default='GET', help="HTTP method (default: GET)")
    parser.add_argument("--data", help="POST data for HTTP requests")
    parser.add_argument("--packet_size", type=int, default=1024, help="Packet size in bytes for TCP/UDP (default: 1024)")
    parser.add_argument("--origin", help="Origin header for WebSocket connections")
    parser.add_argument("--output", help="Save results to JSON file")
    
    args = parser.parse_args()
    
    print("="*60)
    print(" ADVANCED LOAD TESTING TOOL ")
    print("="*60)
    print(f"\n[+] Target: {args.url}")
    print(f"[+] Protocol: {args.protocol.upper()}")
    print(f"[+] Concurrency: {args.concurrency}")
    print(f"[+] Duration: {args.duration} seconds")
    print("\n[!] WARNING: Use this tool responsibly and only on systems")
    print("    you own or have explicit permission to test!")
    print("\n[!] Press Ctrl+C to stop the test\n")
    
    tester = AdvancedLoadTester()
    
    try:
        asyncio.run(tester.run_test(args))

        if args.output and (tester.results or tester.status_counter):
            report = {
                'timestamp': datetime.now().isoformat(),
                'target': args.url,
                'protocol': args.protocol,
                'concurrency': args.concurrency,
                'duration': args.duration,
                'total_connections': sum(tester.status_counter.values()),
                'status_codes': dict(tester.status_counter),
                'errors': dict(tester.error_counter),
                'latency_stats': {
                    'avg': statistics.mean(tester.results) if tester.results else 0,
                    'median': statistics.median(tester.results) if tester.results else 0,
                    'p95': tester.percentile(tester.results, 95),
                    'p99': tester.percentile(tester.results, 99),
                } if tester.results else {}
            }
            
            with open(args.output, 'w') as f:
                json.dump(report, f, indent=2)
            print(f"\n[+] Report saved to {args.output}")
            
    except KeyboardInterrupt:
        print("\n\n[!] Test cancelled by user")
    except Exception as e:
        print(f"\n[!] Error: {e}")

if __name__ == "__main__":
    main()