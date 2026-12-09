FROM mcr.microsoft.com/dotnet/sdk:10.0 AS build
WORKDIR /src
COPY src/Workers/Workers.csproj src/Workers/
RUN dotnet restore src/Workers/Workers.csproj
COPY src/Workers/ src/Workers/
RUN dotnet publish src/Workers/Workers.csproj -c Release -o /app /p:UseAppHost=false

FROM mcr.microsoft.com/dotnet/runtime:10.0
WORKDIR /app
COPY --from=build /app .
ENV DOTNET_gcServer=0
ENV DOTNET_GCHeapHardLimitPercent=0x4B
EXPOSE 9464
ENTRYPOINT ["dotnet", "Workers.dll"]
