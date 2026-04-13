# ---------- Build ----------
FROM mcr.microsoft.com/dotnet/sdk:8.0 AS build
WORKDIR /src
COPY *.csproj ./
RUN dotnet restore
COPY . .
RUN dotnet publish -c Release -o /app/publish

# ---------- Runtime ----------
FROM mcr.microsoft.com/dotnet/aspnet:8.0 AS runtime
WORKDIR /app

# נאזין על 8081 כדי שלא יתנגש עם ה-Producer (8080)
ENV ASPNETCORE_URLS=http://+:8081

# ערכי ברירת מחדל (יוחלפו ב-compose)
ENV RABBIT_HOST=rabbitmq
ENV RABBIT_USER=app
ENV RABBIT_PASS=secret
ENV RABBIT_VHOST=/

COPY --from=build /app/publish .
EXPOSE 8081

ENTRYPOINT ["dotnet", "Consumer.dll"]
