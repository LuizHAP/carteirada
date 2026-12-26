"""Tradução do SQL do SQLite para o Postgres (não precisa de servidor)."""
import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import banco


class TestTraducao(unittest.TestCase):
    def setUp(self):
        self.esq = banco._Esquema("teste")
        unicos = [["ticker", "data"]]
        self.esq._tabelas = {"preco": {"colunas": {"ticker": 1, "data": 1, "valor": 1, "nota": 1}, "identidade": None, "unicos": unicos,
                                       "chave": lambda cols: next((k for k in unicos if set(k) <= set(cols)), None)}}

    def t(self, sql):
        return " ".join(banco._traduzir(sql, self.esq).split())

    def test_nulos_ordenam_como_no_sqlite(self):
        self.assertEqual(self.t("SELECT a FROM t ORDER BY a DESC, b LIMIT ?"), "SELECT a FROM t ORDER BY a DESC NULLS LAST, b NULLS FIRST LIMIT %s")
        self.assertEqual(self.t("SELECT ROW_NUMBER() OVER (PARTITION BY c ORDER BY d DESC) FROM t"),
                         "SELECT ROW_NUMBER() OVER (PARTITION BY c ORDER BY d DESC NULLS LAST ) FROM t")

    def test_replace_volta_a_coluna_ausente_para_o_padrao(self):
        self.assertEqual(self.t("INSERT OR REPLACE INTO preco (ticker, data, valor) VALUES (?, ?, ?)"),
                         "INSERT INTO preco (ticker, data, valor) VALUES (%s, %s, %s) ON CONFLICT (ticker, data) DO UPDATE SET valor = EXCLUDED.valor, nota = DEFAULT")

    def test_upsert_com_coluna_sem_tabela(self):
        r = self.t("INSERT INTO preco (ticker, data, valor) VALUES (?,?,?) ON CONFLICT(ticker, data) DO UPDATE SET valor = MIN(valor, excluded.valor)")
        self.assertTrue(r.endswith("DO UPDATE SET valor = LEAST(preco.valor, excluded.valor)"), r)

    def test_texto_literal_fica_intacto(self):
        self.assertEqual(self.t("SELECT 1 FROM t WHERE a = 'x? :y REAL' AND b LIKE '%z' AND c = :c"),
                         "SELECT 1 FROM t WHERE a = 'x? :y REAL' AND b ILIKE '%%z' AND c = %(c)s")

    def test_max_de_agregacao_nao_vira_greatest(self):
        self.assertEqual(self.t("SELECT MAX(a), MAX(a, b) FROM t"), "SELECT MAX(a), GREATEST(a, b) FROM t")


if __name__ == "__main__":
    unittest.main()
