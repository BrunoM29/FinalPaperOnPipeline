
CREATE DATABASE IF NOT EXISTS Vendas
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE Vendas;

CREATE TABLE IF NOT EXISTS Customers (
    CustomerNumber VARCHAR(64) NOT NULL,
    PRIMARY KEY (CustomerNumber)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS Products (
    ProductCode VARCHAR(32) NOT NULL,
    Name VARCHAR(150) NOT NULL,
    Qtstock INT NOT NULL DEFAULT 0,
    Price DECIMAL(10, 2) NOT NULL DEFAULT 0.00,
    PRIMARY KEY (ProductCode),
    UNIQUE KEY uq_products_name (Name)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS Orders (
    OrderNumber INT NOT NULL,
    CustomerNumber VARCHAR(64) NULL,
    OrderDate DATETIME NOT NULL,
    Discount DECIMAL(10, 2) NOT NULL DEFAULT 0.00,
    PRIMARY KEY (OrderNumber),
    KEY idx_orders_customer (CustomerNumber),
    KEY idx_orders_date (OrderDate),
    CONSTRAINT fk_orders_customer
        FOREIGN KEY (CustomerNumber) REFERENCES Customers(CustomerNumber)
        ON UPDATE CASCADE ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS Payments (
    CheckNumber INT NOT NULL,
    CustomerNumber VARCHAR(64) NULL,
    Amount DECIMAL(10, 2) NOT NULL DEFAULT 0.00,
    PRIMARY KEY (CheckNumber),
    KEY idx_payments_customer (CustomerNumber),
    CONSTRAINT fk_payments_order
        FOREIGN KEY (CheckNumber) REFERENCES Orders(OrderNumber)
        ON UPDATE CASCADE ON DELETE CASCADE,
    CONSTRAINT fk_payments_customer
        FOREIGN KEY (CustomerNumber) REFERENCES Customers(CustomerNumber)
        ON UPDATE CASCADE ON DELETE SET NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS Orderdetails (
    OrderNumber INT NOT NULL,
    ProductCode VARCHAR(32) NOT NULL,
    Qtordered INT NOT NULL,
    PriceEach DECIMAL(10, 2) NOT NULL,
    PRIMARY KEY (OrderNumber, ProductCode),
    CONSTRAINT fk_orderdetails_order
        FOREIGN KEY (OrderNumber) REFERENCES Orders(OrderNumber)
        ON UPDATE CASCADE ON DELETE CASCADE,
    CONSTRAINT fk_orderdetails_product
        FOREIGN KEY (ProductCode) REFERENCES Products(ProductCode)
        ON UPDATE CASCADE ON DELETE RESTRICT
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
