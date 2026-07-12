FROM node:22-alpine AS build

WORKDIR /src

COPY ["DialogService.csproj", "./"]
RUN dotnet restore "DialogService.csproj"

COPY . .
RUN dotnet publish "DialogService.csproj" -c Release -o /app/publish /p:UseAppHost=false

FROM node:22-alpine AS final
WORKDIR /app
COPY --from=build /app/publish .
ENTRYPOINT ["dotnet", "DialogService.dll"]
