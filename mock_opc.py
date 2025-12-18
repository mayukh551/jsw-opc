"""
Mock OPC module for testing without an actual OPC server
Simulates realistic industrial data with 10 sensors (D0-D9)
"""
import random
import time
from datetime import datetime
from jsonFileReader import JSONFileHandler as json

# Global variables for data management
index = 0
data = json.read('ABBLSCRSHR_A1.json')
print(f"Loaded {len(data)} records from ABBLSCRSHR_A1.json")

class MockOPCClient:
    """Mock OPC Client that simulates real OPC server responses"""
    
    def __init__(self):
        self.connected = False
        self.server = None
        self.host = None
        # Store last values for continuity
        self._last_values = {}
        # Initialize D0 and D3 states
        self._d0_state = random.choice([0, 1])
        self._d3_state = 0 if self._d0_state == 1 else random.choice([0, 1])
        
    def connect(self, server, host):
        """Simulate OPC connection"""
        if not self.connected:
            print(f"[MOCK] Connecting to OPC Server: {server} on host: {host}")
            self.server = server
            self.host = host
            self.connected = True
            # Remove delay for faster processing - real connections would be persistent
        return True
    
    def read(self, addresses, update=1, include_error=True):
        """
        Simulate reading OPC tags
        Returns list of tuples: (address, value, quality, timestamp)
        matching the real OpenOPC response format
        """
        global index, data
        
        if not self.connected:
            raise Exception("Not connected to OPC server")
        
        # Handle both single address and list of addresses
        if isinstance(addresses, str):
            addresses = [addresses]
        
        # Ensure we have valid data and index
        if not data or len(data) == 0:
            raise Exception("No data available in ABBLSCRSHR_A1.json")
        
        # Cycle through the data array
        if index >= len(data):
            index = 0
        
        current_record = data[index]
        current_time = current_record["time"]
        # Reduce verbose logging for performance
        if index % 100 == 0:  # Only print every 100th read
            print(f'Reading data from index {index}, time: {current_time}')
        
        results = []
        
        for address in addresses:
            # Extract tag name from address (looking for D0-D9 pattern)
            tag_name = self._extract_tag_name(address)
            
            # Simulate occasional bad quality readings (2% chance)
            if random.random() < 0.02:
                quality = 'Bad'
                value = None
            else:
                quality = 'Good'
                value = self._generate_value_from_json(tag_name, current_record)
            
            # Return format matches OpenOPC: (address, value, quality, timestamp)
            results.append((address, value, quality, current_time))
        
        # Increment index for next read
        index = (index + 1) % len(data)
        
        # If single address was passed, return single tuple
        if len(results) == 1:
            return results[0]
        
        # Reduce logging for performance - only log errors or milestones
        return results
    
    def _extract_tag_name(self, address):
        """Extract the D0-D9 tag name from the full address"""
        # Look for D0-D9 pattern in the address
        for i in range(10):
            tag = f'D{i}'
            if tag in address:
                return tag
        return 'D0'  # Default to D0 if not found
    
    def _generate_value_from_json(self, tag_name, current_record):
        """Extract value from JSON data for the specified tag"""
        
        # Look for the tag in the current record's data array
        tag_data = next((tag for tag in current_record["data"] if tag["tag"] == tag_name), None)
        
        if tag_data is not None:
            # Convert the value to appropriate type
            try:
                value = tag_data["value"]
                # Handle string representations of numbers
                if isinstance(value, str):
                    # Try to convert to float first, then int if it's a whole number
                    try:
                        float_val = float(value)
                        # If it's a whole number, return as int for binary sensors
                        if float_val.is_integer() and tag_name in ['D0', 'D3']:
                            return int(float_val)
                        return float_val
                    except ValueError:
                        return value  # Return as string if can't convert
                else:
                    return float(value) if not isinstance(value, (int, float)) else value
            except (ValueError, TypeError):
                # Minimize error logging for performance
                return 0
        else:
            # If tag not found in JSON, fall back to generated values
            # Minimize warning logging for performance
            return self._generate_fallback_value(tag_name)
    
    def _generate_fallback_value(self, tag_name):
        """Generate fallback values when tag is not found in JSON"""
        
        # D0 and D3: Binary sensors
        if tag_name in ['D0', 'D3']:
            return random.choice([0, 1])
        
        # D1 and D2: Temperature sensors (20-80°C range)
        elif tag_name in ['D1', 'D2']:
            return round(random.uniform(40, 60), 2)
        
        # D4 and D5: Pressure sensors (1-5 bar range)
        elif tag_name in ['D4', 'D5']:
            return round(random.uniform(2, 4), 3)
        
        # D6: Flow rate sensor (10-100 m³/h)
        elif tag_name == 'D6':
            return round(random.uniform(40, 60), 1)
        
        # D7: Level sensor (0-100%)
        elif tag_name == 'D7':
            return round(random.uniform(30, 70), 1)
        
        # D8: Power consumption (50-500 kW)
        elif tag_name == 'D8':
            return round(random.uniform(200, 300), 2)
        
        # D9: RPM/Speed sensor (100-3000 RPM)
        elif tag_name == 'D9':
            return round(random.uniform(1400, 1600), 0)
        
        # Default: return a random value between 0-100
        else:
            return round(random.uniform(0, 100), 2)
    
    def close(self):
        """Simulate closing OPC connection"""
        # Keep connection alive for better performance - real OPC connections are persistent
        # Only disconnect if explicitly required
        return True
    
    def __del__(self):
        """Cleanup on deletion"""
        if hasattr(self, 'connected') and self.connected:
            self.close()


def client():
    """Factory function to create mock OPC client (mimics OpenOPC.client())"""
    return MockOPCClient()


# Simulate OpenOPC module structure
open_opc = type('module', (), {
    'client': client,
    'OPCError': Exception
})()
