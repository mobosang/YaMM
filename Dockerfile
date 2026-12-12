FROM mcr.microsoft.com/dotnet/sdk:10.0 AS onemedia-build
WORKDIR /probe
COPY tools/onemedia/ ./
RUN dotnet publish OneMediaProbe.csproj -c Release -o /out
RUN cp /root/.nuget/packages/recursiveai.onemedia/*/LICENSE-* /out/

FROM mcr.microsoft.com/dotnet/runtime:10.0 AS onemedia-runtime

FROM golang:1.23-alpine AS dataplane-build
WORKDIR /src/dataplane
COPY dataplane/ ./
RUN go mod tidy && mkdir -p /out && CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/sbtg-dataplane ./cmd/yamm-om

FROM scratch AS om-server
COPY --from=dataplane-build /out/yamm-om /yamm-om
USER 65532:65532
EXPOSE 8091
ENTRYPOINT ["/yamm-om"]
CMD ["-addr", ":8091", "-dir", "/data"]

FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 DATA_DIR=/data TZ=Asia/Shanghai
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt && useradd --uid 1000 --create-home app && mkdir /data && chown app:app /data
COPY app ./app
COPY scripts/nova_cd2_compat.py ./nova_cd2_compat.py
COPY --from=dataplane-build /out/sbtg-dataplane /usr/local/bin/sbtg-dataplane
COPY --from=dataplane-build /out/yamm-om /usr/local/bin/yamm-om
COPY --from=onemedia-runtime /usr/share/dotnet /opt/onemedia/dotnet
COPY --from=onemedia-build /out /opt/onemedia/probe
ARG YAMM_BUILD_REF
ENV YAMM_BUILD_REF="${YAMM_BUILD_REF}"
USER app
VOLUME ["/data"]
EXPOSE 8080 19799 29991
HEALTHCHECK --interval=30s --timeout=5s CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/healthz')"
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080", "--no-access-log"]
