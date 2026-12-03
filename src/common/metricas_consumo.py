from collections import defaultdict
from datetime import datetime
from math import ceil, fsum


def medir_latencias_ms(
    ocorrido: datetime,
    lido_em: datetime,
    leitura_s: float,
    gravacao_s: float,
) -> tuple[float, float] | None:
    idade_s = (lido_em - ocorrido).total_seconds()
    if idade_s < 0:
        return None
    ate_gravacao_s = idade_s + (gravacao_s - leitura_s)
    return idade_s * 1000, ate_gravacao_s * 1000


def calcular_taxa(quantidade: int, duracao_s: float) -> float:
    return quantidade / duracao_s


class JanelaConsumo:
    def __init__(self, inicio_s: float) -> None:
        self._reiniciar(inicio_s)

    def _reiniciar(self, inicio_s: float) -> None:
        self.inicio_s = inicio_s
        self.confirmadas = 0
        self.futuros = 0
        self.soma_leitura = 0.0
        self.soma_gravacao = 0.0
        self.max_leitura = 0.0
        self.max_gravacao = 0.0
        self.duracoes_ms: dict[str, list[float]] = defaultdict(list)
        self.rejeicoes = 0

    def registrar_etapa(self, etapa: str, duracao_s: float) -> None:
        self.duracoes_ms[etapa].append(duracao_s * 1000)

    def registrar_rejeicao(self) -> None:
        self.rejeicoes += 1

    def registrar(self, latencias: list[tuple[float, float] | None]) -> None:
        self.confirmadas += len(latencias)
        for latencia in latencias:
            if latencia is None:
                self.futuros += 1
                continue
            leitura, gravacao = latencia
            self.soma_leitura += leitura
            self.soma_gravacao += gravacao
            self.max_leitura = max(self.max_leitura, leitura)
            self.max_gravacao = max(self.max_gravacao, gravacao)

    def resumir(self, agora_s: float) -> dict | None:
        duracao_s = agora_s - self.inicio_s
        if duracao_s < 5:
            return None
        amostras = self.confirmadas - self.futuros
        etapas = {}
        for nome, duracoes in self.duracoes_ms.items():
            ordenadas = sorted(duracoes)
            quantidade = len(ordenadas)
            etapas[nome] = {
                "amostras": quantidade,
                "p50": ordenadas[ceil(0.50 * quantidade) - 1],
                "p95": ordenadas[ceil(0.95 * quantidade) - 1],
                "max": ordenadas[-1],
                "total": fsum(ordenadas),
            }
        resumo = {
            "etapas_ms": etapas,
            "mensagens_dlq": self.rejeicoes,
            "duracao_s": duracao_s,
            "mensagens_confirmadas": self.confirmadas,
            "mensagens_por_s": calcular_taxa(self.confirmadas, duracao_s),
            "amostras_latencia": amostras,
            "horarios_futuros": self.futuros,
            "idade_leitura_media_ms": self.soma_leitura / amostras
            if amostras
            else None,
            "idade_leitura_max_ms": self.max_leitura if amostras else None,
            "ate_gravacao_media_ms": self.soma_gravacao / amostras
            if amostras
            else None,
            "ate_gravacao_max_ms": self.max_gravacao if amostras else None,
        }
        self._reiniciar(agora_s)
        return resumo
