//import {Component, OnInit, ViewChild} from '@angular/core';
import {MatPaginator} from '@angular/material/paginator';
import {MatTableDataSource} from '@angular/material/table';

import { Component, OnInit, ViewChild,Input,AfterViewInit  } from '@angular/core';
import { Trade } from '../../models/trade.model';
//import {MatPaginator} from '@angular/material/paginator';
//import {MatTableDataSource} from '@angular/material/table';
import { CommonModule } from '@angular/common';
import { HttpClient, HttpEventType, HttpResponse } from '@angular/common/http';
import { Observable } from 'rxjs';
import { FileUploadService } from '../../services/file-upload.service';
import { Router } from '@angular/router';
 import { PageEvent } from '@angular/material/paginator';
 
@Component({
  selector: 'app-show-record',
  templateUrl: './show-record.component.html',
  styleUrl: './show-record.component.css'
})
export class ShowRecordComponent implements OnInit {

   // @ViewChild(MatPaginator) paginator: MatPaginator | undefined;
    //dataSource: MatTableDataSource<any> | undefined;
     //dataSource = new MatTableDataSource<any>(); // Replace 'any' with your data type
        @ViewChild(MatPaginator)
  paginator!: MatPaginator;
         dataSource!: MatTableDataSource<any>;
    pageSize = 10;
    pageSizeOptions = [5,10, 50, 100];
    displayedColumns = ['id', 'user_id', 'title', 'completed'];

    constructor(private http: HttpClient) { }

    ngOnInit(): void {
        this.fetchData();
    }
    ngAfterViewInit() {
        this.dataSource.paginator = this.paginator;
      }//http://localhost:8081/records
    fetchData(): void {
        this.http.get('http://localhost:8081/records').subscribe(
            (response: any) => {
              //alert(response);
                this.dataSource = new MatTableDataSource(response);
                this.dataSource.paginator = this.paginator;
            }
        );
    }

   filter($event:any): void {
        this.dataSource.filter = 
            $event.target.value.trim().toLowerCase();
    }
}

