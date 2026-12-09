# build
FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/Motor/Motor.csproj src/Motor/
RUN dotnet restore src/Motor/Motor.csproj
COPY src/Motor/ src/Motor/
RUN dotnet publish src/Motor/Motor.csproj -c Release -o /app /p:UseAppHost=false

# runtime
FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app .
ENV DOTNET_gcServer=0
ENV DOTNET_GCHeapHardLimitPercent=0x4B
EXPOSE 9464
ENTRYPOINT ["dotnet", "Motor.dll"]
