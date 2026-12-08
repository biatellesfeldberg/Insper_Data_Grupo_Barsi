"""Converte o CSV de leads exportado pelo app_sdr.py para o formato de importação da 3C.

Regras da 3C seguidas aqui (Central de Ajuda 3C Plus, "Importar Lista na 3C+" e
"Envio de listas de mailing através de integração"):
  - arquivo CSV separado por vírgula;
  - telefone com DDD, só dígitos, sem o 55, celular com o 9 (ex.: 11987654321);
    celular antigo de 8 dígitos recebe o 9 na frente;
  - uma coluna identificadora única por cliente (aqui, o CNPJ);
  - no máximo 500.000 linhas e 15 MB por arquivo (aqui com margem de segurança).

Não altera o arquivo de entrada. Gera um ou mais arquivos novos.

Uso:
  py -3.12 converter_3c.py C:\\teste_exportacoes\\leads_....csv
  py -3.12 converter_3c.py entrada.csv --saida C:\\listas_3c --nome campanha_sp
"""
from __future__ import annotations

import argparse
import csv
import sys
from pathlib import Path

MAX_LINHAS = 450_000          # limite da 3C: 500.000
MAX_BYTES = 14 * 1024 * 1024  # limite da 3C: 15 MB

# Mesmas listas do pipeline.py, para as regras nunca divergirem.
# A cópia local só é usada se o conversor rodar fora da pasta do projeto.
try:
    from pipeline import DDDS_BR as DDDS_VALIDOS, TELEFONES_PLACEHOLDER
except ImportError:
    DDDS_VALIDOS = {
        11, 12, 13, 14, 15, 16, 17, 18, 19, 21, 22, 24, 27, 28, 31, 32, 33, 34, 35, 37, 38,
        41, 42, 43, 44, 45, 46, 47, 48, 49, 51, 53, 54, 55, 61, 62, 63, 64, 65, 66, 67, 68, 69,
        71, 73, 74, 75, 77, 79, 81, 82, 83, 84, 85, 86, 87, 88, 89,
        91, 92, 93, 94, 95, 96, 97, 98, 99,
    }
    TELEFONES_PLACEHOLDER = {"12345678", "123456789"}

# Colunas da saída: as três primeiras são as que a 3C trata de forma especial.
# contato_1/contato_2 têm o mesmo nome e significado do app (DDD + número).
# No app, telefone_1/telefone_2 são o número SEM DDD, por isso não usamos esses nomes.
SAIDA_FIXA = ["cnpj", "contato_1", "contato_2"]
# Colunas do app que seguem para a 3C como informação extra (aparecem na tela do SDR).
EXTRAS = ["razao_social", "nome_fantasia", "setor", "descricao_cnae", "uf",
          "nome_municipio", "porte_empresa", "capital_social", "correio_eletronico"]
PORTES = {"00": "Não informado", "01": "Microempresa", "03": "Empresa de pequeno porte",
          "05": "Demais empresas"}


def limpar_celula(valor: str | None) -> str:
    """Tira a proteção contra fórmulas que o app coloca (o ' no início)."""
    valor = (valor or "").strip()
    # Mesma regra do app (celulas_csv): ele olha o texto ignorando espaços no início.
    if valor.startswith("'") and valor[1:].lstrip()[:1] in ("=", "+", "-", "@"):
        valor = valor[1:]
    return valor


def telefone_3c(valor: str) -> str | None:
    """Devolve o telefone no formato da 3C (DDD + número, só dígitos) ou None se inválido."""
    digitos = "".join(c for c in valor if c.isdigit())
    # O pipeline aceita DDD com zero na frente ("011") e junta o texto original,
    # então o contato pode vir como 011987654321. Nenhum DDD começa com 0.
    digitos = digitos.lstrip("0")
    if len(digitos) in (12, 13) and digitos.startswith("55"):
        digitos = digitos[2:]  # a 3C pede sem o código do país
    if len(digitos) not in (10, 11):
        return None
    if int(digitos[:2]) not in DDDS_VALIDOS:
        return None
    numero = digitos[2:]
    if len(numero) == 9 and numero[0] != "9":
        return None  # 9 dígitos só existe para celular, começando com 9
    if len(numero) == 8 and numero[0] in "6789":
        numero = "9" + numero  # celular no formato antigo: a 3C pede "sempre inclua o dígito 9"
        digitos = digitos[:2] + numero
    if len(set(numero)) == 1 or numero in TELEFONES_PLACEHOLDER:
        return None  # 99999999, 12345678... (mesma lista do pipeline)
    return digitos


def cnpj_valido(cnpj: str) -> bool:
    """Confere os dois dígitos verificadores do CNPJ."""
    if len(cnpj) != 14 or len(set(cnpj)) == 1:
        return False
    def dv(base, pesos):
        resto = sum(int(n) * p for n, p in zip(base, pesos)) % 11
        return "0" if resto < 2 else str(11 - resto)
    d1 = dv(cnpj[:12], [5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2])
    return cnpj[12:] == d1 + dv(cnpj[:12] + d1, [6, 5, 4, 3, 2, 9, 8, 7, 6, 5, 4, 3, 2])


def codificacao(caminho: Path) -> str:
    """O app grava UTF-8; o Excel em português salva em ANSI (cp1252)."""
    try:
        with caminho.open(encoding="utf-8-sig") as arq:
            for _ in arq:
                pass
        return "utf-8-sig"
    except UnicodeDecodeError:
        return "cp1252"


def ler_entrada(caminho: Path):
    with caminho.open(encoding=codificacao(caminho), newline="") as arq:
        # O separador é decidido pelo cabeçalho, que nunca tem vírgula nem ponto e vírgula
        # nos nomes. Os dados podem ter vírgula (capital "2000000,00", descrições de CNAE).
        cabecalho = arq.readline()
        arq.seek(0)
        separador = ";" if cabecalho.count(";") >= cabecalho.count(",") else ","
        leitor = csv.DictReader(arq, delimiter=separador)
        colunas = leitor.fieldnames or []
        faltando = [c for c in ("cnpj", "contato_1") if c not in colunas]
        if faltando:
            raise ValueError(f"O CSV de entrada não tem as colunas {faltando}. "
                             "Exporte com as colunas padrão do app (inclui cnpj e contato_1).")
        for linha in leitor:
            yield colunas, {k: limpar_celula(v) for k, v in linha.items() if k}


class Escritor:
    """Escreve vários arquivos, abrindo o próximo ao chegar no limite de linhas ou bytes."""

    def __init__(self, pasta: Path, nome: str, colunas: list[str]):
        self.pasta, self.nome, self.colunas = pasta, nome, colunas
        self.arquivos: list[tuple[Path, int]] = []
        self.arq = None

    def _abrir(self):
        self.fechar()
        caminho = self.pasta / f"{self.nome}_parte{len(self.arquivos) + 1:02d}.csv"
        self.arq = caminho.open("w", encoding="utf-8", newline="")
        self.writer = csv.writer(self.arq, delimiter=",", quoting=csv.QUOTE_MINIMAL)
        self.writer.writerow(self.colunas)
        self.arquivos.append((caminho, 0))

    def escrever(self, linha: list[str]):
        if self.arq is None or self.arquivos[-1][1] >= MAX_LINHAS or self.arq.tell() >= MAX_BYTES:
            self._abrir()
        self.writer.writerow(linha)
        caminho, n = self.arquivos[-1]
        self.arquivos[-1] = (caminho, n + 1)

    def fechar(self):
        if self.arq is not None:
            self.arq.close()
            self.arq = None


def converter(entrada: Path, pasta: Path, nome: str) -> dict:
    pasta.mkdir(parents=True, exist_ok=True)
    stats = dict(lidas=0, gravadas=0, sem_cnpj=0, cnpj_repetido=0, sem_telefone=0,
                 telefones_invalidos=0, telefone_repetido_na_empresa=0,
                 nove_adicionado=0, cnpj_zero_recuperado=0)
    vistos: set[str] = set()
    escritor = None
    extras: list[str] = []
    try:
        for colunas, linha in ler_entrada(entrada):
            if escritor is None:
                extras = [c for c in EXTRAS if c in colunas]
                escritor = Escritor(pasta, nome, SAIDA_FIXA + extras)
            stats["lidas"] += 1
            cnpj = "".join(c for c in linha.get("cnpj", "") if c.isdigit())
            if 12 <= len(cnpj) < 14 and cnpj_valido(cnpj.zfill(14)):
                cnpj = cnpj.zfill(14)  # o Excel apaga zeros à esquerda; só recupera se o DV confere
                stats["cnpj_zero_recuperado"] += 1
            if len(cnpj) != 14:
                stats["sem_cnpj"] += 1
                continue
            if cnpj in vistos:
                stats["cnpj_repetido"] += 1
                continue
            telefones = []
            for coluna in ("contato_1", "contato_2"):
                bruto = linha.get(coluna, "")
                if not bruto:
                    continue
                tel = telefone_3c(bruto)
                if tel and len(tel) == 11 and len("".join(c for c in bruto if c.isdigit()).lstrip("0")) == 10:
                    stats["nove_adicionado"] += 1
                if tel is None:
                    stats["telefones_invalidos"] += 1
                elif tel in telefones:
                    stats["telefone_repetido_na_empresa"] += 1
                else:
                    telefones.append(tel)
            if not telefones:
                stats["sem_telefone"] += 1
                continue
            vistos.add(cnpj)
            telefones += [""] * (2 - len(telefones))
            valores_extras = [PORTES.get(linha.get(c, ""), linha.get(c, "")) if c == "porte_empresa"
                              else linha.get(c, "") for c in extras]
            escritor.escrever([cnpj, *telefones, *valores_extras])
            stats["gravadas"] += 1
    finally:
        if escritor is not None:
            escritor.fechar()
    stats["arquivos"] = escritor.arquivos if escritor else []
    return stats


def main() -> int:
    p = argparse.ArgumentParser(description="Converte o CSV de leads para o formato da 3C.")
    p.add_argument("entrada", type=Path, help="CSV exportado pelo app_sdr.py")
    p.add_argument("--saida", type=Path, help="Pasta de saída (padrão: a mesma da entrada)")
    p.add_argument("--nome", help="Prefixo dos arquivos (padrão: nome da entrada + _3c)")
    a = p.parse_args()

    entrada = a.entrada.expanduser().resolve()
    if not entrada.is_file():
        p.error(f"Arquivo não encontrado: {entrada}")
    pasta = (a.saida or entrada.parent).expanduser().resolve()
    nome = a.nome or f"{entrada.stem}_3c"
    if any(pasta.glob(f"{nome}_parte*.csv")):
        p.error(f"Já existem arquivos {nome}_parte*.csv em {pasta}. Use outro --nome ou apague os antigos.")

    s = converter(entrada, pasta, nome)
    br = lambda n: f"{n:,}".replace(",", ".")
    print(f"Lidas: {br(s['lidas'])} · gravadas: {br(s['gravadas'])}")
    for chave, texto in [("sem_telefone", "sem telefone válido"), ("cnpj_repetido", "CNPJ repetido"),
                         ("sem_cnpj", "CNPJ inválido"), ("telefones_invalidos", "telefones descartados"),
                         ("telefone_repetido_na_empresa", "telefone 2 igual ao 1"),
                         ("nove_adicionado", "celulares com o 9 adicionado"),
                         ("cnpj_zero_recuperado", "CNPJs com zero à esquerda recuperado")]:
        if s[chave]:
            print(f"  {texto}: {br(s[chave])}")
    if not s["gravadas"]:
        print("Nenhuma empresa com telefone válido. Nada foi gerado.")
        for caminho, _ in s["arquivos"]:
            caminho.unlink(missing_ok=True)
        return 1
    print("Arquivos para a 3C:")
    for caminho, n in s["arquivos"]:
        print(f"  {caminho}  ({br(n)} linhas)")
    print("\nAo importar na 3C, marque: cnpj = IDENTIFICADOR; contato_1 e contato_2 = DDD + TELEFONE.")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, csv.Error) as exc:
        sys.exit(f"Não foi possível converter: {exc}")