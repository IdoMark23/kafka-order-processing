# ============================
# 1) Build stage (SDK)
# ============================
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src

COPY *.csproj ./
RUN dotnet restore

COPY . .
RUN dotnet publish -c Release -o /app/publish

# ============================
# 2) Runtime stage (ASP.NET)
# ============================
FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app

# ה־API יאזין על 8080 בכל הממשקים בתוך הקונטיינר
ENV ASPNETCORE_URLS=http://+:8080

# ערכי ברירת מחדל—ישתנו ב-compose
ENV RABBIT_HOST=rabbitmq
ENV RABBIT_USER=app
ENV RABBIT_PASS=secret

COPY --from=build /app/publish .
EXPOSE 8080

ENTRYPOINT ["dotnet", "Producer.dll"]
