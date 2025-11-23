import requests

response = requests.get("https://api.github.com")

print(response.status_code)
print(response.json())

# #adding query parameters
# params = {"q": "python", "limit": 5}
# r1 = requests.get("https://api.example.com/search", params=params) #automatically formats as: https://api.example.com/search?q=python&limit=5
#
# #adding headers:
# headers = {"Authorization": "Bearer YOUR_TOKEN"}
# r2 = requests.get("https://api.example.com/me", headers=headers)
#
# #post with JSON body
# data = {"name": "Nikola", "age": 23}
# r3 = requests.post("https://api.example.com/users", json=data)

url = "https://catfact.ninja/fact"

response = requests.get(url)
response.raise_for_status()

data = response.json()
print("Random cat fact:", data["fact"])